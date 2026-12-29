/*
 * Activation.java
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

import com.apple.foundationdb.async.AsyncUtil;
import com.apple.foundationdb.record.ByteArrayContinuation;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.RecordCursorContinuation;
import com.apple.foundationdb.record.RecordCursorEndContinuation;
import com.apple.foundationdb.record.RecordCursorResult;
import com.apple.foundationdb.record.RecordCursorStartContinuation;
import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IControlFlowFragment;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionVisitor;
import com.apple.foundationdb.record.ir.fragments.IFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueLoopFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConcatenationFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedVarFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.fragments.IWhileFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.INarrowingFragment;
import com.apple.foundationdb.record.ir.fragments.IUnionConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagsConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedCaptureReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedForFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLocalReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementVisitor;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.ISubscriptFragment;
import com.apple.foundationdb.record.ir.fragments.ISwitchFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.apple.foundationdb.record.ir.resolution.SlotLayout;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * One run of one body: of the program, of a closure for one call, or of a stream block for one cursor of its stream.
 * An activation holds the top of a chain of environments, see {@link Environment}: the top environment is the position
 * of the run, and the chain holds the variables. It also holds the captures of the closure or the stream block, which a
 * lookup reads after the chain.
 *
 * <p>The run loop executes the statements of the top environment one at a time, with a visitor of statements, see
 * {@link StatementVisitor}. The method of each kind of statement has two parts. Part 1 evaluates the expression of the
 * statement, which gives a future, because a call of an extern function can wait. Part 2 finishes the statement with
 * the value: a {@code let} writes its slot, an {@code if} chooses a block, and so on. If the future is complete, part
 * 2 runs at once. Otherwise part 2 runs as a callback on the future, so no thread waits, and the top environment stays
 * at the statement until the callback runs. The loop then continues once the statement is finished.</p>
 *
 * <p>The run of a stream block gives the results of a cursor, see {@link StreamBlockCursor}. Its run loop stops at a
 * yield, at a yield break, and at the end of the block, and the top environment keeps the position. The next call of
 * {@link #next} continues the run loop from there. A consume opens a cursor on its stream, and the end of a case of
 * the consume pulls the next result of that cursor. So the end of a block can wait, as a statement can.</p>
 *
 * <p>Environments are immutable: a step creates a new environment, with the next position, instead of changing the
 * old one. So a reference to the top environment is a snapshot of the whole position, and the continuation of a result
 * of a stream block keeps one, see {@link StreamBlockContinuation}. Only the slots of one run of a block are shared by
 * the environments of that run. The slot of a {@code let} is written once, before any statement can read it. The slot
 * of a var changes with each assignment, so a continuation copies the values of the vars when it is created.</p>
 *
 * <p>The continuation of a result of a stream block holds the state of the stream block at the yield. For each consume
 * that is running, it also holds the continuation that the input of the consume returned with the current element,
 * which the consume case stores. A guarded consume also stores the continuation before the element. A continuation
 * holds no cursor of an input, because a cursor changes when the run reads it again. So the activation keeps the
 * cursors, see {@link #openCursors}, and not the environments.</p>
 *
 * <p>A continuation has a byte form, see {@link StreamBlockContinuation}, which a run of the program in another
 * transaction resumes from. The bytes hold the path from the body of the stream block to the position, and only the
 * values on the path that a resume cannot compute again: the state of each consume, the element of each value case,
 * the index of each for loop, the reason of a stopped case, the continuations of the inputs, the value of each var, and
 * the inputs of the vars, see {@link #record}. A resume replays the path, see {@link #replay}: it computes the
 * {@code let}s on the path again, opens the inputs of the consumes on the path after their last results, and finishes
 * each value case on the path with the element from the continuation. A guarded consume first reads its element again,
 * see {@link IConsumeFragment#isGuarded()}.</p>
 *
 * <p>A resume computes a statement again with the values that the vars had when the statement ran first: a
 * {@code let}, the value of an if let, the array of a for loop, and the stream of a consume. So when such a statement
 * reads vars, the run records their values, the inputs of the statement, and the continuation holds them. The replay
 * writes them to the slots of the vars before it computes the statement. At the end of the replay, each var has the
 * value from the continuation. The inputs of a statement are only the vars that its expression reads itself: a
 * {@code let} that reads another {@code let} gets its value right, since the replay computed the other one first.</p>
 */
final class Activation {
    @Nonnull
    private final Execution execution;
    /**
     * The values of the captures of the closure or the stream block, or no values for the program. The list accepts
     * {@code null}.
     */
    @Nonnull
    private final List<Object> captures;
    /**
     * The stream block of an activation of a stream block, whose hash code each continuation holds, or {@code null}
     * for the program and for a closure.
     */
    @Nullable
    private final IResolvedStreamBlockFragment streamBlock;
    /**
     * The continuation that the next call of {@link #next} resumes from before it runs, see {@link #replay}, or
     * {@code null}.
     */
    @Nullable
    private Tuple resumeFrom;
    @Nonnull
    private final StatementVisitor statementVisitor = new StatementVisitor();
    @Nonnull
    private final ExpressionVisitor expressionVisitor = new ExpressionVisitor();
    /**
     * The cursors that the consumes of the run opened and that have not ended, by consume. A consume is a statement,
     * so its loop ends before the next statement starts, and a consume cannot contain itself. So the run has at most
     * one cursor for each consume. The cursors are closed when the stream block stops or ends, or when its cursor is
     * closed.
     */
    @Nonnull
    private final Map<IResolvedConsumeFragment, RecordCursor<QueryResult>> openCursors = new IdentityHashMap<>();
    /**
     * The position of the run, or {@code null} once the run has ended.
     */
    @Nullable
    private Environment top;
    /**
     * The value of the run once it has ended: the result of the closure, or the value of the program.
     */
    @Nullable
    private Object result;
    /**
     * The next result of the cursor of the stream block, once the run has reached a yield, a yield break, or the end of
     * the block. The run loop stops when it is set.
     */
    @Nullable
    private RecordCursorResult<QueryResult> streamResult;

    private Activation(@Nonnull final Execution execution, @Nonnull final List<Object> captures,
                       @Nullable final IResolvedStreamBlockFragment streamBlock) {
        this.execution = execution;
        this.captures = captures;
        this.streamBlock = streamBlock;
    }

    /**
     * Creates the activation of a program. The value of the program is the value of its last statement, if that
     * statement is an expression.
     */
    @Nonnull
    static Activation ofProgram(@Nonnull final Execution execution, @Nonnull final IResolvedProgramFragment program) {
        final List<IStatementFragment> statements = program.statements();
        final int valueIndex =
                !statements.isEmpty() && statements.get(statements.size() - 1) instanceof IExpressionFragment
                ? statements.size() - 1
                : -1;
        final Activation activation = new Activation(execution, Collections.emptyList(), null);
        activation.push(null, statements, program.slotCount(), Collections.emptyList(), new Body(valueIndex));
        return activation;
    }

    /**
     * Creates the activation of one call of a closure. The arguments are the first variables of the body, as the
     * parameters are, see {@link SlotLayout#boundVariables(IClosureFragment)}. A body of a single expression gives
     * its value, unless the closure returns {@code void}; any other body gives its result with a return.
     */
    @Nonnull
    static Activation ofClosure(@Nonnull final Execution execution, @Nonnull final IResolvedClosureFragment closure,
                                @Nonnull final List<Object> captures, @Nonnull final List<Object> arguments) {
        final int valueIndex = closure.resultType().isVoid() || closure.body().value().isEmpty() ? -1 : 0;
        final Activation activation = new Activation(execution, captures, null);
        activation.push(null, closure.body(), arguments, new Body(valueIndex));
        return activation;
    }

    /**
     * Creates the activation of one cursor of the stream of a stream block. The activation runs the block from its
     * start, or from the position of a continuation of a result of an earlier cursor on the stream, see
     * {@link #replay}. The construct of the block binds no variables, so its first variables are its {@code let}s.
     *
     * @throws RecordCoreException if the continuation belongs to another stream block
     */
    @Nonnull
    static Activation ofStreamBlock(@Nonnull final Execution execution,
                                    @Nonnull final IResolvedStreamBlockFragment streamBlock,
                                    @Nonnull final List<Object> captures, @Nullable final byte[] continuation) {
        final Activation activation = new Activation(execution, captures, streamBlock);
        activation.push(null, streamBlock.body(), Collections.emptyList(), StreamBody.INSTANCE);
        if (continuation != null) {
            final Tuple resumeFrom = Tuple.fromBytes(continuation);
            // the stable hash code of the stream block tells if the continuation belongs to it
            if (resumeFrom.getLong(0) != streamBlock.hashCode()) {
                throw new RecordCoreException("a continuation of a stream block can resume only that stream block");
            }
            activation.resumeFrom = resumeFrom;
        }
        return activation;
    }

    /**
     * Runs the activation of a program or a closure to its end.
     *
     * @return a future of the value of the run
     */
    @Nonnull
    CompletableFuture<Object> start() {
        return guardedRun().thenApply(ignored -> result);
    }

    /**
     * Runs the activation of a stream block to its next result: to the next yield, to a yield break, or to the end of
     * the block. The run for the result after it continues from there.
     *
     * @return a future of the next result of the cursor of the stream block
     */
    @Nonnull
    CompletableFuture<RecordCursorResult<QueryResult>> next() {
        final Tuple continuation = resumeFrom;
        final CompletableFuture<Void> ran;
        if (continuation == null) {
            ran = guardedRun();
        } else {
            resumeFrom = null;
            ran = guarded(() -> replay(continuation)).thenCompose(ignored -> guardedRun());
        }
        return ran.thenApply(ignored -> {
            // the run of a stream block stops only when it has a result, since a stream block cannot return
            final RecordCursorResult<QueryResult> next = Objects.requireNonNull(streamResult);
            streamResult = null;
            return next;
        });
    }

    /**
     * Closes the cursors of the consumes that have not ended.
     */
    void closeCursors() {
        openCursors.values().forEach(RecordCursor::close);
        openCursors.clear();
    }

    /**
     * Runs the run loop, and turns an exception of the run into a failed future, so that a caller always gets a
     * future.
     */
    @Nonnull
    private CompletableFuture<Void> guardedRun() {
        return guarded(this::run);
    }

    /**
     * Runs a step of the run, and turns an exception of the step into a failed future.
     */
    @Nonnull
    private static CompletableFuture<Void> guarded(@Nonnull final Supplier<CompletableFuture<Void>> step) {
        try {
            return step.get();
        } catch (final RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * The run loop: runs statements until the run ends, until the run of a stream block has its next result, or until
     * a statement or the end of a block has to wait for a future.
     */
    @Nonnull
    private CompletableFuture<Void> run() {
        while (top != null && streamResult == null) {
            final Environment environment = top;
            final CompletableFuture<Void> finished = environment.next == environment.statements.size()
                    ? environment.owner.end(this, environment)
                    : environment.statements.get(environment.next).accept(statementVisitor);
            if (!finished.isDone() || finished.isCompletedExceptionally()) {
                return finished.thenCompose(ignored -> run());
            }
        }
        return AsyncUtil.DONE;
    }

    /**
     * Runs part 2 of a statement with the value of part 1: at once if the value is there, and as a callback on the
     * future otherwise.
     *
     * @return a future that completes once the statement is finished
     */
    @Nonnull
    private static <T> CompletableFuture<Void> finish(@Nonnull final CompletableFuture<T> value,
                                                      @Nonnull final Consumer<T> part2) {
        if (value.isDone() && !value.isCompletedExceptionally()) {
            part2.accept(value.getNow(null));
            return AsyncUtil.DONE;
        }
        return value.thenAccept(part2);
    }

    /**
     * Runs part 2 of a statement that can wait itself, as the pull of a consume does: at once if the value of part 1 is
     * there, and as a callback on the future otherwise.
     *
     * @return a future that completes once the statement is finished
     */
    @Nonnull
    private static <T> CompletableFuture<Void> finishAsync(@Nonnull final CompletableFuture<T> value,
                                                           @Nonnull final Function<T, CompletableFuture<Void>> part2) {
        if (value.isDone() && !value.isCompletedExceptionally()) {
            return part2.apply(value.getNow(null));
        }
        return value.thenCompose(part2);
    }

    /**
     * Advances an environment past its current statement, and makes the result the top.
     */
    @Nonnull
    private Environment advance(@Nonnull final Environment environment) {
        final Environment advanced = environment.advance();
        top = advanced;
        return advanced;
    }

    /**
     * Pushes a new environment for a run of a block, with the values of the variables that its construct binds in
     * its first slots, and makes it the top. Resolution counted the slots of the block.
     */
    private void push(@Nullable final Environment parent, @Nonnull final IResolvedBlockFragment block,
                      @Nonnull final List<?> boundValues, @Nonnull final Owner owner) {
        push(parent, block.statements(), block.slotCount(), boundValues, owner);
    }

    /**
     * Pushes a new environment for a run of statements with the given number of slots, with the values of the
     * variables that the construct of the statements binds in the first slots, and makes it the top.
     */
    private void push(@Nullable final Environment parent, @Nonnull final List<IStatementFragment> statements,
                      final int slotCount, @Nonnull final List<?> boundValues, @Nonnull final Owner owner) {
        final Object[] slots = new Object[slotCount];
        for (int i = 0; i < boundValues.size(); i++) {
            slots[i] = boundValues.get(i);
        }
        top = new Environment(parent, statements, 0, slots, new Object[statements.size()][], owner,
                boundValues.size(), 0);
    }

    /**
     * Pushes a new environment for a block of an if, an else, or a case of a switch, whose construct binds no
     * variables.
     *
     * @param blockIndex the index of the block in the blocks of its statement, see {@link IControlFlowFragment#blocks()}
     */
    private void pushBranch(@Nonnull final Environment parent, @Nonnull final IBlockFragment block,
                            final int blockIndex) {
        push(parent, resolved(block), Collections.emptyList(), new Branch(blockIndex));
    }

    /**
     * Returns a block of a statement of control flow as the resolved block that it is. The statement holds its blocks
     * with the type of both kinds of blocks, but linking takes only programs whose blocks are all resolved, see
     * {@link ExecutableProgram#link}.
     */
    @Nonnull
    private static IResolvedBlockFragment resolved(@Nonnull final IBlockFragment block) {
        return (IResolvedBlockFragment)block;
    }

    /**
     * Opens a cursor on the stream of a consume.
     *
     * @param continuation the bytes of the continuation of the input that the cursor starts after, or {@code null}, for
     *        a cursor from the start of the stream
     */
    private void open(@Nonnull final IResolvedConsumeFragment consume, @Nonnull final StreamValue stream,
                      @Nullable final byte[] continuation) {
        Preconditions.checkState(!openCursors.containsKey(consume), "a consume can run again only after its loop ends");
        openCursors.put(consume, stream.open(execution, continuation));
    }

    /**
     * Pulls the next result of the stream of a consume, and pushes the case of the consume for it. The environment of
     * the case has the parent of the consume, which continues after the consume once the loop is left. A consume in the
     * rest of the value case of a changed element reads nothing, see {@link #isDropping}: its input has no more
     * elements, and it has no cursor.
     *
     * @param before the continuation of the input before the result: the continuation of the result before it, or the
     *        continuation that the cursor of the input was opened with
     */
    @Nonnull
    private CompletableFuture<Void> pull(@Nonnull final Environment parent,
                                         @Nonnull final IResolvedConsumeFragment consume,
                                         @Nullable final Object state,
                                         @Nonnull final RecordCursorContinuation before) {
        if (isDropping(parent)) {
            pushCase(parent, consume, state, before, RecordCursorResult.exhausted());
            return AsyncUtil.DONE;
        }
        return finish(Objects.requireNonNull(openCursors.get(consume)).onNext(),
                next -> pushCase(parent, consume, state, before, next));
    }

    /**
     * Pushes the case of a consume for a result of its stream: the value case for an element, the end case at the end
     * of the stream, and the stopped case for a stop before the end. Without an end case, the end of the stream leaves
     * the loop.
     */
    private void pushCase(@Nonnull final Environment parent, @Nonnull final IResolvedConsumeFragment consume,
                          @Nullable final Object state, @Nonnull final RecordCursorContinuation before,
                          @Nonnull final RecordCursorResult<QueryResult> next) {
        final RecordCursorContinuation after = next.getContinuation();
        if (next.hasNext()) {
            final Object element = RecordValues.value(Objects.requireNonNull(next.get()), consume.elementType());
            pushValueCase(parent, consume, state, element, before, after, false);
        } else if (next.getNoNextReason().isSourceExhausted()) {
            final Optional<IResolvedBlockFragment> endCase = consume.endCase();
            if (endCase.isPresent()) {
                push(parent, endCase.get(), caseValues(consume, state),
                        new ConsumeCase(consume, CaseKind.END, state, null, after, false));
            } else {
                leaveLoop(parent, consume);
            }
        } else {
            push(parent, consume.stoppedCase(), caseValues(consume, state, stopReason(next.getNoNextReason())),
                    new ConsumeCase(consume, CaseKind.STOPPED, state, null, after, false));
        }
    }

    /**
     * Pushes the value case of a consume for an element.
     *
     * @param before the continuation of the input before the element, from which a guarded consume reads the element
     *        again at a resume; the case keeps it only for a guarded consume, so it can be {@code null} for another one
     * @param after the continuation of the input after the element
     * @param isDropping whether the rest of the case gives no results, because the element changed, see
     *        {@link IConsumeFragment#isGuarded()}
     */
    private void pushValueCase(@Nonnull final Environment parent, @Nonnull final IResolvedConsumeFragment consume,
                               @Nullable final Object state, @Nullable final Object element,
                               @Nullable final RecordCursorContinuation before,
                               @Nonnull final RecordCursorContinuation after, final boolean isDropping) {
        push(parent, consume.valueCase(), caseValues(consume, state, element), new ConsumeCase(consume,
                CaseKind.VALUE, state, consume.isGuarded() ? before : null, after, isDropping));
    }

    /**
     * Returns whether an environment is in the rest of the value case of a changed element of a guarded consume, see
     * {@link IConsumeFragment#isGuarded()}, also in a block or a case of a consume in that value case. There, a yield
     * gives no result, and a consume reads nothing: its input has no more elements.
     */
    private static boolean isDropping(@Nonnull final Environment environment) {
        for (Environment current = environment; current != null; current = current.parent) {
            if (current.owner instanceof ConsumeCase consumeCase && consumeCase.isDropping()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Leaves the loop of a consume: closes the cursor of its stream, and continues after the consume. A resume into
     * the end case opens no cursor, since the input has ended, see {@link #replay}.
     */
    private void leaveLoop(@Nonnull final Environment parent, @Nonnull final IResolvedConsumeFragment consume) {
        Optional.ofNullable(openCursors.remove(consume)).ifPresent(RecordCursor::close);
        top = parent;
    }

    /**
     * Ends the run of a stream block with its last result: a stop, or the end of its stream.
     */
    private void endStream(@Nonnull final RecordCursorResult<QueryResult> last) {
        closeCursors();
        streamResult = last;
        top = null;
    }

    /**
     * Returns the continuation of a result of the stream block at a position of its run.
     */
    @Nonnull
    private StreamBlockContinuation continuationAt(@Nonnull final Environment position) {
        return new StreamBlockContinuation(position, Objects.requireNonNull(streamBlock).hashCode(),
                execution.program());
    }

    /**
     * Records the inputs of a statement that a resume computes again: the values of the vars that its expression reads,
     * see {@link Activation}. Only the run of a stream block records, since only a stream block has continuations.
     *
     * @param environment the environment of the statement
     * @param index the index of the statement in its block
     */
    private void record(@Nonnull final Environment environment, final int index) {
        if (streamBlock == null) {
            return;
        }
        final List<IResolvedLocalReferenceFragment> reads = varReads(environment, index);
        if (reads.isEmpty()) {
            return;
        }
        final Object[] values = new Object[reads.size()];
        for (int i = 0; i < reads.size(); i++) {
            values[i] = environment.at(reads.get(i).depth()).slots[reads.get(i).slot()];
        }
        environment.inputs[index] = values;
    }

    /**
     * Returns the references to vars that the expression of a statement reads itself, in the order of the expression,
     * once for each var: the expression of a {@code let}, the value of an if let, the array of a for loop, or the
     * stream of a consume. A closure or a stream block in the expression cannot use a var, so the references in their
     * bodies do not count.
     *
     * @param environment the environment of the statement
     * @param index the index of the statement in its block
     */
    @Nonnull
    private static List<IResolvedLocalReferenceFragment> varReads(@Nonnull final Environment environment,
                                                                  final int index) {
        final IStatementFragment statement = environment.statements.get(index);
        final IExpressionFragment expression;
        if (statement instanceof IResolvedLetFragment let) {
            expression = let.expression();
        } else if (statement instanceof IResolvedIfLetFragment ifLet) {
            expression = ifLet.value();
        } else if (statement instanceof IResolvedForFragment loop) {
            expression = loop.sequence();
        } else if (statement instanceof IResolvedConsumeFragment consume) {
            expression = consume.stream();
        } else {
            return Collections.emptyList();
        }
        final List<IResolvedLocalReferenceFragment> reads = new ArrayList<>();
        new FragmentRewriter() {
            @Nonnull
            @Override
            protected IExpressionFragment rewriteResolvedReference(@Nonnull final IResolvedReferenceFragment reference) {
                if (reference instanceof IResolvedLocalReferenceFragment local && !reads.contains(local)
                        && isVarSlot(environment.at(local.depth()), local.slot())) {
                    reads.add(local);
                }
                return reference;
            }

            @Nonnull
            @Override
            protected IExpressionFragment rewriteResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
                return closure;
            }

            @Nonnull
            @Override
            protected IExpressionFragment rewriteResolvedStreamBlock(
                    @Nonnull final IResolvedStreamBlockFragment block) {
                return block;
            }
        }.rewriteExpression(expression);
        return reads;
    }

    /**
     * Returns whether a slot of the run of a block is the slot of a var.
     */
    private static boolean isVarSlot(@Nonnull final Environment environment, final int slot) {
        return varSlots(environment.statements, environment.firstLetSlot).stream()
                .anyMatch(varSlot -> varSlot.slot() == slot);
    }

    /**
     * Returns the vars of a block: the index of the statement of each var, its slot, and its type. The {@code let}s and
     * the vars of a block have the slots after the variables that the construct of the block binds, in the order of
     * the statements, see {@link SlotLayout}.
     *
     * @param statements the statements of the block
     * @param firstLetSlot the slot of the first {@code let} or var of the block
     */
    @Nonnull
    static List<VarSlot> varSlots(@Nonnull final List<IStatementFragment> statements, final int firstLetSlot) {
        final List<VarSlot> varSlots = new ArrayList<>();
        int count = 0;
        for (int i = 0; i < statements.size(); i++) {
            final IStatementFragment statement = statements.get(i);
            if (statement instanceof IResolvedVarFragment var) {
                varSlots.add(new VarSlot(i, firstLetSlot + count, var.type()));
                count++;
            } else if (statement instanceof IResolvedLetFragment) {
                count++;
            }
        }
        return varSlots;
    }

    /**
     * A var of a block, see {@link #varSlots}.
     *
     * @param statementIndex the index of the statement of the var in its block
     * @param slot the slot of the var
     * @param type the type of the var
     */
    record VarSlot(int statementIndex, int slot, @Nonnull IType type) {
    }

    /**
     * The vars of one block on the path of a continuation: the values of the live vars that the block declared before
     * its position, and the inputs of the statements before its position that the replay computes again and that read
     * vars, see {@link #record} and {@link Liveness}. The byte form
     * is a tuple of two tuples: the tuple forms of the values in the order of the slots, and for each statement with
     * inputs, its index and the tuple forms of its inputs in the order of {@link #varReads}.
     *
     * @param next the index of the next statement of the block in the continuation: the vars before it have values
     * @param values the values of the vars, in the order of their slots
     * @param inputs the inputs of the statements, by the index of the statement
     * @param liveness what the continuation of the block needs at its position
     */
    private record VarData(int next, @Nonnull List<Object> values, @Nonnull Map<Integer, Object[]> inputs,
                           @Nonnull Liveness liveness) {
        /**
         * The tuple of a block without vars and without inputs, which a new run of a block has.
         */
        @Nonnull
        static final Tuple NONE = Tuple.from(Tuple.from(), Tuple.from());

        /**
         * Returns the liveness of a block at a position, which the encoding and the decoding compute alike.
         */
        @Nonnull
        private static Liveness liveness(@Nonnull final Environment environment, final int next,
                                         final boolean isLast) {
            return Liveness.of(environment.statements, environment.firstLetSlot, next, isLast);
        }

        /**
         * Returns the tuple form of the vars of a block at a position, with the values that the continuation copied.
         *
         * @param environment the environment of the block
         * @param next the index of the next statement of the block in the continuation
         * @param isLast whether the block is the last one of the path, see {@link Liveness#of}
         * @param values the values of the vars of the block when the continuation was created, by slot
         */
        @Nonnull
        static Tuple encode(@Nonnull final Environment environment, final int next, final boolean isLast,
                            @Nonnull final Object[] values, @Nonnull final ExecutableProgram program) {
            final Liveness liveness = liveness(environment, next, isLast);
            final List<Object> encodedValues = new ArrayList<>();
            for (final VarSlot varSlot : varSlots(environment.statements, environment.firstLetSlot)) {
                if (varSlot.statementIndex() < next && liveness.isLiveVar(varSlot.slot())) {
                    encodedValues.add(TupleValues.encode(varSlot.type(), values[varSlot.slot()], program));
                }
            }
            final List<Object> encodedInputs = new ArrayList<>();
            for (int i = 0; i < Math.min(next, environment.inputs.length); i++) {
                final Object[] inputs = environment.inputs[i];
                if (inputs != null && liveness.keepsInputs(i)) {
                    final List<IResolvedLocalReferenceFragment> reads = varReads(environment, i);
                    final List<Object> encoded = new ArrayList<>(inputs.length);
                    for (int j = 0; j < inputs.length; j++) {
                        encoded.add(TupleValues.encode(reads.get(j).type(), inputs[j], program));
                    }
                    encodedInputs.add(Tuple.from(i, Tuple.fromList(encoded)));
                }
            }
            return Tuple.from(Tuple.fromList(encodedValues), Tuple.fromList(encodedInputs));
        }

        /**
         * Returns the vars of a block from their tuple form, see {@link #encode}.
         *
         * @param environment the environment of the block, which the replay has just created
         * @param next the index of the next statement of the block in the continuation
         * @param isLast whether the block is the last one of the path, see {@link Liveness#of}
         */
        @Nonnull
        static VarData decode(@Nonnull final Activation activation, @Nonnull final Environment environment,
                              final int next, final boolean isLast, @Nonnull final Tuple vars) {
            final ExecutableProgram program = activation.execution.program();
            final Liveness liveness = liveness(environment, next, isLast);
            final Tuple encodedValues = vars.getNestedTuple(0);
            final List<Object> values = new ArrayList<>();
            int position = 0;
            for (final VarSlot varSlot : varSlots(environment.statements, environment.firstLetSlot)) {
                if (varSlot.statementIndex() < next && liveness.isLiveVar(varSlot.slot())) {
                    values.add(TupleValues.decode(varSlot.type(), encodedValues.get(position++), program));
                }
            }
            final Map<Integer, Object[]> inputs = new HashMap<>();
            // a tuple gives its nested tuples as lists from getItems, so the entries are read by their positions
            final Tuple encodedInputs = vars.getNestedTuple(1);
            for (int k = 0; k < encodedInputs.size(); k++) {
                final Tuple entry = encodedInputs.getNestedTuple(k);
                final int index = (int)entry.getLong(0);
                final List<IResolvedLocalReferenceFragment> reads = varReads(environment, index);
                final Tuple encoded = entry.getNestedTuple(1);
                final Object[] decoded = new Object[reads.size()];
                for (int j = 0; j < reads.size(); j++) {
                    decoded[j] = TupleValues.decode(reads.get(j).type(), encoded.get(j), program);
                }
                inputs.put(index, decoded);
            }
            return new VarData(next, values, inputs, liveness);
        }

        /**
         * Writes the inputs of a statement to the slots of the vars that it reads, before the replay computes the
         * statement again, and records them for the continuations of the resumed run.
         *
         * @param environment the environment of the statement
         * @param index the index of the statement in its block
         */
        void restoreInputs(@Nonnull final Environment environment, final int index) {
            final Object[] values = inputs.get(index);
            if (values == null) {
                return;
            }
            final List<IResolvedLocalReferenceFragment> reads = varReads(environment, index);
            for (int i = 0; i < reads.size(); i++) {
                environment.at(reads.get(i).depth()).slots[reads.get(i).slot()] = values[i];
            }
            environment.inputs[index] = values;
        }

        /**
         * Writes the values of the live vars of the block to their slots. A dead var keeps no value, since nothing
         * reads it after the position, see {@link Liveness}.
         */
        void restoreValues(@Nonnull final Environment environment) {
            int position = 0;
            for (final VarSlot varSlot : varSlots(environment.statements, environment.firstLetSlot)) {
                if (varSlot.statementIndex() < next && liveness.isLiveVar(varSlot.slot())) {
                    environment.slots[varSlot.slot()] = values.get(position++);
                }
            }
        }
    }

    /**
     * Rebuilds the position of a continuation, see {@link StreamBlockContinuation}, before the run continues from it.
     * The body of the stream block is the top when the replay starts. For each block on the path, the replay computes
     * the {@code let}s before the statement that started the next block again. It skips the other statements before
     * that statement: they finished before the position, and nothing of them is left but their yields. Then it starts
     * the next block as the statement did, with the values from the continuation:
     * <ul>
     *     <li>a block of an if or a switch: the block of the continuation, without the condition;</li>
     *     <li>the then block of an if let: the value again;</li>
     *     <li>an iteration of a for loop: the array again, and the element at the index of the continuation;</li>
     *     <li>the value case of a consume: the element from the continuation, and the stream again, opened after the
     *     element. A guarded consume first reads the element again, see {@link #enterGuardedValueCase};</li>
     *     <li>the end case and the stopped case: the state and the reason from the continuation, without the
     *     input;</li>
     *     <li>the pull of the next result of a consume: the stream again, opened after the last result.</li>
     * </ul>
     * The data can have changed since the continuation was created. So the path can end early: an if let whose value
     * is null and a for loop whose array is shorter continue from their statement as a run does. A value case does
     * not end early: it finishes with the element from the continuation, also if the element changed or is gone. So
     * the state of the consume agrees with the results that the stream gave before the continuation. In the rest of
     * the value case of a changed element, a consume reads nothing, see {@link #isDropping}, so the replay opens no
     * input there.
     */
    @Nonnull
    private CompletableFuture<Void> replay(@Nonnull final Tuple continuation) {
        final List<Runnable> varValues = new ArrayList<>();
        return replay(Objects.requireNonNull(top), (int)continuation.getLong(1), continuation.getNestedTuple(2),
                continuation, 3, varValues)
                // the vars get the values of the position once the replay has computed everything on the path
                .thenRun(() -> varValues.forEach(Runnable::run));
    }

    /**
     * Replays the path in one block, whose environment is new, and then in the blocks of the frames from a position of
     * the continuation on.
     *
     * @param next the index of the next statement of the block at the position
     * @param vars the values of the vars of the block and the inputs of its statements, see {@link VarData}
     * @param continuation the continuation, whose items from the fourth on are the frames of the path
     * @param position the position of the frame of the next block in the continuation
     * @param varValues the steps that give the vars of the blocks of the path their values, which run at the end
     */
    @Nonnull
    private CompletableFuture<Void> replay(@Nonnull final Environment environment, final int next,
                                           @Nonnull final Tuple vars, @Nonnull final Tuple continuation,
                                           final int position, @Nonnull final List<Runnable> varValues) {
        // before the last block of the path, the statement before the next one started the next block of the path
        final boolean isLast = position == continuation.size();
        final VarData data = VarData.decode(this, environment, next, isLast, vars);
        varValues.add(() -> data.restoreValues(environment));
        return computeLets(environment, isLast ? next : next - 1, data).thenCompose(atStatement -> {
            if (isLast) {
                top = atStatement;
                return AsyncUtil.DONE;
            }
            final Tuple frame = continuation.getNestedTuple(position);
            data.restoreInputs(atStatement, atStatement.next);
            return enter(atStatement, frame, continuation).thenCompose(entered -> entered == null
                    ? AsyncUtil.DONE
                    : replay(entered, (int)frame.getLong(1), frame.getNestedTuple(frame.size() - 1), continuation,
                            position + 1, varValues));
        });
    }

    /**
     * Computes the {@code let}s of a block again, up to a statement, and skips the other statements. A {@code let}
     * that read vars is computed with the values that the vars had then, see {@link #record}. A var is not computed
     * again: its slot gets the value from the continuation at the end of the replay. A {@code let} that nothing after
     * the position reads is not computed either, see {@link Liveness}: its slot stays empty.
     *
     * @param data the values of the vars of the block and the inputs of its statements
     * @return a future of the environment of the block at the statement
     */
    @Nonnull
    private CompletableFuture<Environment> computeLets(@Nonnull final Environment environment, final int limit,
                                                       @Nonnull final VarData data) {
        Environment current = environment;
        while (current.next < limit) {
            final IStatementFragment statement = current.statements.get(current.next);
            if (statement instanceof IResolvedLetFragment && !data.liveness().isReplayedLet(current.next)) {
                // nothing after the position reads the let, see Liveness
                current = current.advanceAfterLet();
            } else if (statement instanceof IResolvedLetFragment let) {
                top = current;
                data.restoreInputs(current, current.next);
                final CompletableFuture<Object> value = evaluate(let.expression());
                final Environment atLet = current;
                if (!value.isDone() || value.isCompletedExceptionally()) {
                    return value.thenCompose(arrived -> {
                        atLet.slots[atLet.nextLetSlot()] = arrived;
                        return computeLets(atLet.advanceAfterLet(), limit, data);
                    });
                }
                current.slots[current.nextLetSlot()] = value.getNow(null);
                current = current.advanceAfterLet();
            } else if (statement instanceof IResolvedVarFragment) {
                current = current.advanceAfterLet();
            } else {
                current = current.advance();
            }
        }
        return CompletableFuture.completedFuture(current);
    }

    /**
     * Starts the next block of the path at a statement of control flow, with the values of a frame of a continuation.
     *
     * @return a future of the environment of the new block, or of {@code null} if the replay ends at the statement
     */
    @Nonnull
    private CompletableFuture<Environment> enter(@Nonnull final Environment atStatement, @Nonnull final Tuple frame,
                                                 @Nonnull final Tuple continuation) {
        final IStatementFragment statement = atStatement.statements.get(atStatement.next);
        final Environment advanced = atStatement.advance();
        // the expressions of the statement are evaluated where the statement is
        top = atStatement;
        final FrameKind kind = FrameKind.values()[(int)frame.getLong(0)];
        if (kind == FrameKind.BRANCH) {
            return enterBranch(statement, advanced, (int)frame.getLong(2));
        }
        if (kind == FrameKind.LOOP) {
            return enterLoop((IResolvedForFragment)statement, advanced, (int)frame.getLong(2));
        }
        if (kind == FrameKind.WHILE) {
            // the run of the body continues without the condition, as the block of an if does
            push(advanced, resolved(((IWhileFragment)statement).body()), Collections.emptyList(),
                    new WhileLoop(atStatement.next));
            return CompletableFuture.completedFuture(top);
        }
        return enterConsume((IResolvedConsumeFragment)statement, advanced, kind, frame, continuation);
    }

    @Nonnull
    private CompletableFuture<Environment> enterBranch(@Nonnull final IStatementFragment statement,
                                                       @Nonnull final Environment advanced, final int blockIndex) {
        if (statement instanceof IResolvedIfLetFragment ifLet && blockIndex == 0) {
            return evaluate(ifLet.value()).thenApply(value -> {
                if (value == null) {
                    // the value is null now, so the if let runs again from the top, which is still its statement
                    return null;
                }
                push(advanced, ifLet.thenBlock(), Collections.singletonList(value), new Branch(0));
                return top;
            });
        }
        pushBranch(advanced, ((IControlFlowFragment)statement).blocks().get(blockIndex), blockIndex);
        return CompletableFuture.completedFuture(top);
    }

    @Nonnull
    private CompletableFuture<Environment> enterLoop(@Nonnull final IResolvedForFragment loop,
                                                     @Nonnull final Environment advanced, final int index) {
        return evaluate(loop.sequence()).thenApply(value -> {
            final List<?> elements = (List<?>)Objects.requireNonNull(value);
            if (index >= elements.size()) {
                // the array is shorter now, so the loop has ended
                top = advanced;
                return null;
            }
            push(advanced, loop.body(), Collections.singletonList(elements.get(index)), new Loop(elements, index));
            return top;
        });
    }

    @Nonnull
    private CompletableFuture<Environment> enterConsume(@Nonnull final IResolvedConsumeFragment consume,
                                                        @Nonnull final Environment advanced,
                                                        @Nonnull final FrameKind kind, @Nonnull final Tuple frame,
                                                        @Nonnull final Tuple continuation) {
        if (kind == FrameKind.END_CASE) {
            // the input has ended, so the end case needs no cursor
            final Object state = decodeState(consume, frame.get(2));
            push(advanced, consume.endCase().orElseThrow(), caseValues(consume, state),
                    new ConsumeCase(consume, CaseKind.END, state, null, RecordCursorEndContinuation.END, false));
            return CompletableFuture.completedFuture(top);
        }
        if (kind == FrameKind.STOPPED_CASE) {
            // the stopped case ends with a yield break on every path, so it pulls no result and needs no cursor
            final Object state = decodeState(consume, frame.get(2));
            final RecordCursorContinuation stop = continuationOf(frame.getBytes(3));
            final Object reason = stopReason(RecordCursor.NoNextReason.values()[(int)frame.getLong(4)]);
            push(advanced, consume.stoppedCase(), caseValues(consume, state, reason),
                    new ConsumeCase(consume, CaseKind.STOPPED, state, null, stop, false));
            return CompletableFuture.completedFuture(top);
        }
        if (kind == FrameKind.PULL) {
            // the pull of the next result after the value case or the stopped case
            final Object state = decodeState(consume, frame.get(1));
            final byte[] after = frame.getBytes(2);
            return evaluate(consume.stream()).thenCompose(stream -> {
                if (!isDropping(advanced)) {
                    open(consume, (StreamValue)Objects.requireNonNull(stream), after);
                }
                top = advanced;
                return pull(advanced, consume, state, continuationOf(after)).thenApply(ignored -> null);
            });
        }
        final Object state = decodeState(consume, frame.get(2));
        final byte[] after = frame.getBytes(3);
        final Object storedElement = frame.get(4);
        final Object element = TupleValues.decode(consume.elementType(), storedElement, execution.program());
        // only a guarded consume stores the continuation before the element, and whether the case gives no results
        final byte[] before = consume.isGuarded() ? frame.getBytes(5) : null;
        final boolean isDroppingCase = consume.isGuarded() && frame.getBoolean(6);
        return evaluate(consume.stream()).thenCompose(value -> {
            final StreamValue stream = (StreamValue)Objects.requireNonNull(value);
            if (isDropping(advanced)) {
                // a consume in the rest of the value case of a changed element reads nothing, so it needs no cursor
                pushValueCase(advanced, consume, state, element, continuationOf(before), continuationOf(after),
                        isDroppingCase);
                return CompletableFuture.completedFuture(top);
            }
            if (consume.isGuarded() && !isDroppingCase) {
                return enterGuardedValueCase(consume, advanced, stream, state, storedElement, element, before, after,
                        continuation);
            }
            // a case that gives no results compared its element at an earlier resume, so it does not compare again
            open(consume, stream, after);
            pushValueCase(advanced, consume, state, element, continuationOf(before), continuationOf(after),
                    isDroppingCase);
            return CompletableFuture.completedFuture(top);
        });
    }

    /**
     * Enters the value case of a guarded consume, see {@link IConsumeFragment#isGuarded()}. The replay opens the input
     * before the element, and reads the element again:
     * <ul>
     *     <li>If it is the same element, the case continues with the element that the replay read, which keeps its
     *     query result, see {@link RecordValues}. The cursor continues after it.</li>
     *     <li>If the element changed, or if the input has no more elements, the case continues with the element from
     *     the continuation, and gives no more results. The cursor continues after the old position of the
     *     element.</li>
     *     <li>If the input stops before it gives the element again, the consume cannot compare. Then the stream block
     *     stops at once, with the continuation that it resumed from, so that a later resume compares again.</li>
     * </ul>
     *
     * @param storedElement the tuple form of the element from the continuation
     * @param element the element from the continuation
     * @param continuation the continuation that the replay rebuilds
     * @return a future of the environment of the value case, or of {@code null} if the stream block stops
     */
    @Nonnull
    private CompletableFuture<Environment> enterGuardedValueCase(@Nonnull final IResolvedConsumeFragment consume,
                                                                 @Nonnull final Environment advanced,
                                                                 @Nonnull final StreamValue stream,
                                                                 @Nullable final Object state,
                                                                 @Nullable final Object storedElement,
                                                                 @Nullable final Object element,
                                                                 @Nullable final byte[] before,
                                                                 @Nullable final byte[] after,
                                                                 @Nonnull final Tuple continuation) {
        open(consume, stream, before);
        return Objects.requireNonNull(openCursors.get(consume)).onNext().thenApply(next -> {
            if (next.hasNext() && isSameElement(consume, storedElement, Objects.requireNonNull(next.get()))) {
                pushCase(advanced, consume, state, continuationOf(before), next);
                return top;
            }
            if (!next.hasNext() && !next.getNoNextReason().isSourceExhausted()) {
                endStream(RecordCursorResult.withoutNextValue(ByteArrayContinuation.fromNullable(continuation.pack()),
                        next.getNoNextReason()));
                return null;
            }
            Objects.requireNonNull(openCursors.remove(consume)).close();
            open(consume, stream, after);
            pushValueCase(advanced, consume, state, element, continuationOf(before), continuationOf(after), true);
            return top;
        });
    }

    /**
     * Returns whether an element that a guarded consume read again is the element from a continuation: whether their
     * tuple forms are the same.
     *
     * @param storedElement the tuple form of the element from the continuation
     * @param element the element that the consume read again
     */
    private boolean isSameElement(@Nonnull final IResolvedConsumeFragment consume,
                                  @Nullable final Object storedElement, @Nonnull final QueryResult element) {
        final Object readAgain = TupleValues.encode(consume.elementType(),
                RecordValues.value(element, consume.elementType()), execution.program());
        return Arrays.equals(Tuple.from(storedElement).pack(), Tuple.from(readAgain).pack());
    }

    /**
     * Returns the state of a consume from the tuple form that a continuation holds.
     */
    @Nullable
    private Object decodeState(@Nonnull final IResolvedConsumeFragment consume, @Nullable final Object element) {
        final Optional<IType> stateType = consume.stateType();
        return stateType.isEmpty() ? null : TupleValues.decode(stateType.get(), element, execution.program());
    }

    /**
     * Returns the continuation of an input from its bytes. The bytes of the start of an input are {@code null}.
     */
    @Nonnull
    private static RecordCursorContinuation continuationOf(@Nullable final byte[] bytes) {
        return bytes == null ? RecordCursorStartContinuation.START : ByteArrayContinuation.fromNullable(bytes);
    }

    /**
     * Returns the values of the variables that the end case of a consume binds: the state, if the consume has one. The
     * list accepts {@code null}.
     */
    @Nonnull
    private static List<Object> caseValues(@Nonnull final IResolvedConsumeFragment consume,
                                           @Nullable final Object state) {
        final List<Object> values = new ArrayList<>(1);
        if (consume.initialState().isPresent()) {
            values.add(state);
        }
        return values;
    }

    /**
     * Returns the values of the variables that the value case or the stopped case of a consume binds, in the order of
     * {@link SlotLayout#boundVariables(IConsumeFragment, IConsumeFragment.Case)}: the state, if the consume has one,
     * and then the binding of the case. The list accepts {@code null}.
     */
    @Nonnull
    private static List<Object> caseValues(@Nonnull final IResolvedConsumeFragment consume,
                                           @Nullable final Object state, @Nullable final Object binding) {
        final List<Object> values = caseValues(consume, state);
        values.add(binding);
        return values;
    }

    /**
     * Returns the value of the type of the reasons why a stream stops, see {@link IConsumeFragment#STOP_REASON_TYPE},
     * for the reason why a cursor stopped: the value whose number is the ordinal of the reason.
     */
    @Nonnull
    private Descriptors.EnumValueDescriptor stopReason(@Nonnull final RecordCursor.NoNextReason reason) {
        final IEnumType type = IConsumeFragment.STOP_REASON_TYPE;
        final IEnumType.Value value = type.values()
                .stream()
                .filter(candidate -> candidate.number() == reason.ordinal())
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("the end of a stream is not a stop"));
        return execution.program().enumValue(type, value);
    }

    /**
     * Returns the reason why a cursor stops for a value of the type of the reasons: the reason whose ordinal is the
     * number of the value.
     */
    @Nonnull
    private static RecordCursor.NoNextReason noNextReason(@Nonnull final Object reason) {
        return RecordCursor.NoNextReason.values()[((Descriptors.EnumValueDescriptor)reason).getNumber()];
    }

    /**
     * Evaluates an expression with the visitor of expressions, see {@link ExpressionVisitor}.
     */
    @Nonnull
    private CompletableFuture<Object> evaluate(@Nonnull final IExpressionFragment expression) {
        return expression.accept(expressionVisitor);
    }

    /**
     * Evaluates expressions from left to right, one after the other. A future that is complete takes the fast path,
     * so a sequence of complete futures does not nest callbacks.
     *
     * @return a future of the values, in a list that accepts {@code null}
     */
    @Nonnull
    private CompletableFuture<List<Object>> evaluateAll(@Nonnull final List<IExpressionFragment> expressions) {
        return evaluateFrom(expressions, 0, new ArrayList<>(expressions.size()));
    }

    @Nonnull
    private CompletableFuture<List<Object>> evaluateFrom(@Nonnull final List<IExpressionFragment> expressions,
                                                         final int start, @Nonnull final List<Object> values) {
        for (int i = start; i < expressions.size(); i++) {
            final CompletableFuture<Object> value = evaluate(expressions.get(i));
            if (!value.isDone() || value.isCompletedExceptionally()) {
                final int next = i + 1;
                return value.thenCompose(arrived -> {
                    values.add(arrived);
                    return evaluateFrom(expressions, next, values);
                });
            }
            values.add(value.getNow(null));
        }
        return CompletableFuture.completedFuture(Collections.unmodifiableList(values));
    }

    /**
     * Returns the value of a literal at run time. An enum value is the value of the enum descriptor in the type
     * repository of the program, as a field of a message holds it.
     */
    @Nullable
    private Object literalValue(@Nonnull final ILiteralFragment literal) {
        final Object value = literal.value();
        if (value instanceof IEnumType.Value enumValue) {
            return execution.program().enumValue((IEnumType)literal.type(), enumValue);
        }
        return value;
    }

    /**
     * Reads a variable of the current body: in the environment that is as many parents away from the top as the
     * depth of the reference says.
     */
    @Nullable
    private Object read(@Nonnull final IResolvedLocalReferenceFragment reference) {
        Environment environment = currentEnvironment();
        for (int i = 0; i < reference.depth(); i++) {
            environment = Objects.requireNonNull(environment.parent);
        }
        return environment.slots[reference.slot()];
    }

    /**
     * Copies the values of the captures of a closure or a stream block, where its expression is evaluated.
     *
     * @return the values, in a list that accepts {@code null}
     */
    @Nonnull
    private List<Object> captureValues(@Nonnull final List<IResolvedReferenceFragment> references) {
        final List<Object> values = new ArrayList<>(references.size());
        for (final IResolvedReferenceFragment reference : references) {
            // a reference reads a variable and does not wait, so its future is complete
            values.add(evaluate(reference).getNow(null));
        }
        return Collections.unmodifiableList(values);
    }

    /**
     * Reads a field of a record, which can have come with the query result of an element of a stream, see
     * {@link RecordValues}.
     */
    @Nullable
    private Object field(@Nonnull final IType recordType, @Nonnull final Object record, final int ordinal) {
        return MessageValues.field(RecordValues.message(record),
                execution.program().cascadesRecordType((IRecordType)recordType), ordinal);
    }

    @Nullable
    private static Object element(@Nonnull final List<?> array, final int index) {
        if (index < 0 || index >= array.size()) {
            throw new RecordCoreException("an array subscript must be a position in the array")
                    .addLogInfo("index", index)
                    .addLogInfo("size", array.size());
        }
        return array.get(index);
    }

    @Nonnull
    private Environment currentEnvironment() {
        return Objects.requireNonNull(top);
    }

    /**
     * Executes one statement of the top environment. Each method evaluates the expression of its statement, part 1,
     * and gives {@link #finish} part 2, which runs when the value is there. Part 2 works on the environment of the
     * statement, which the method takes before part 1 starts.
     */
    private final class StatementVisitor implements IStatementVisitor<CompletableFuture<Void>> {
        @Nonnull
        @Override
        public CompletableFuture<Void> visitExpression(@Nonnull final IExpressionFragment expression) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(expression), value -> {
                // the only expression of the body of a closure, or the last statement of the program, gives the
                // value of the body
                if (environment.next == environment.owner.valueIndex()) {
                    result = value;
                }
                advance(environment);
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitLet(@Nonnull final ILetFragment let) {
            // linking rejects a let with a name, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitResolvedLet(@Nonnull final IResolvedLetFragment let) {
            final Environment environment = currentEnvironment();
            record(environment, environment.next);
            return finish(evaluate(let.expression()), value -> {
                environment.slots[environment.nextLetSlot()] = value;
                top = environment.advanceAfterLet();
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitVar(@Nonnull final IVarFragment var) {
            // linking rejects a var with a name, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitResolvedVar(@Nonnull final IResolvedVarFragment var) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(var.expression()), value -> {
                environment.slots[environment.nextLetSlot()] = value;
                top = environment.advanceAfterLet();
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitAssignment(@Nonnull final IAssignmentFragment assignment) {
            // linking rejects an assignment with a name, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitResolvedAssignment(
                @Nonnull final IResolvedAssignmentFragment assignment) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(assignment.expression()), value -> {
                final IResolvedLocalReferenceFragment target = assignment.target();
                environment.at(target.depth()).slots[target.slot()] = value;
                advance(environment);
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitWhile(@Nonnull final IWhileFragment loop) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(loop.condition()), value -> {
                final Environment advanced = advance(environment);
                if (Boolean.TRUE.equals(value)) {
                    // the end of the body evaluates the condition again, see WhileLoop
                    push(advanced, resolved(loop.body()), Collections.emptyList(), new WhileLoop(environment.next));
                }
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitBreak(@Nonnull final IBreakFragment aBreak) {
            final Environment environment = currentEnvironment();
            return environment.owner.breakLoop(Activation.this, environment);
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitContinueLoop(@Nonnull final IContinueLoopFragment aContinue) {
            final Environment environment = currentEnvironment();
            return environment.owner.continueLoop(Activation.this, environment);
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitIf(@Nonnull final IIfFragment anIf) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(anIf.condition()), value -> {
                final Environment advanced = advance(environment);
                if (Boolean.TRUE.equals(value)) {
                    pushBranch(advanced, anIf.thenBlock(), 0);
                } else {
                    anIf.elseBlock().ifPresent(elseBlock -> pushBranch(advanced, elseBlock, 1));
                }
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitBlockStatement(@Nonnull final IBlockStatementFragment blockStatement) {
            // the block runs once, as the block of an if whose condition is true
            pushBranch(advance(currentEnvironment()), blockStatement.block(), 0);
            return CompletableFuture.completedFuture(null);
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitIfLet(@Nonnull final IIfLetFragment ifLet) {
            // linking rejects an if let with a name, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitResolvedIfLet(@Nonnull final IResolvedIfLetFragment ifLet) {
            final Environment environment = currentEnvironment();
            record(environment, environment.next);
            return finish(evaluate(ifLet.value()), value -> {
                final Environment advanced = advance(environment);
                if (value != null) {
                    push(advanced, ifLet.thenBlock(), Collections.singletonList(value), new Branch(0));
                } else {
                    ifLet.elseBlock().ifPresent(elseBlock -> pushBranch(advanced, elseBlock, 1));
                }
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitSwitch(@Nonnull final ISwitchFragment aSwitch) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(aSwitch.value()), value -> {
                final Environment advanced = advance(environment);
                final int number = ((Descriptors.EnumValueDescriptor)Objects.requireNonNull(value)).getNumber();
                // the blocks of a switch are the bodies of its cases in order, and then its default block
                final List<ISwitchFragment.Case> cases = aSwitch.cases();
                for (int i = 0; i < cases.size(); i++) {
                    if (cases.get(i).values().stream().anyMatch(caseValue -> caseValue.number() == number)) {
                        pushBranch(advanced, cases.get(i).body(), i);
                        return;
                    }
                }
                aSwitch.defaultBlock().ifPresent(block -> pushBranch(advanced, block, cases.size()));
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitFor(@Nonnull final IForFragment loop) {
            // linking rejects a for loop with a name, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitResolvedFor(@Nonnull final IResolvedForFragment loop) {
            final Environment environment = currentEnvironment();
            record(environment, environment.next);
            return finish(evaluate(loop.sequence()), value -> {
                final Environment advanced = advance(environment);
                final List<?> elements = (List<?>)Objects.requireNonNull(value);
                if (!elements.isEmpty()) {
                    push(advanced, loop.body(), Collections.singletonList(elements.get(0)), new Loop(elements, 0));
                }
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitConsume(@Nonnull final IConsumeFragment consume) {
            // linking rejects a consume with names, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitResolvedConsume(@Nonnull final IResolvedConsumeFragment consume) {
            final Environment environment = currentEnvironment();
            record(environment, environment.next);
            // the stream, and then the initial value of the state, in the order of the text
            final ImmutableList.Builder<IExpressionFragment> expressions = ImmutableList.builder();
            expressions.add(consume.stream());
            consume.initialState().ifPresent(expressions::add);
            return finishAsync(evaluateAll(expressions.build()), values -> {
                final Environment advanced = advance(environment);
                if (!isDropping(advanced)) {
                    open(consume, (StreamValue)Objects.requireNonNull(values.get(0)), null);
                }
                return pull(advanced, consume, consume.initialState().isPresent() ? values.get(1) : null,
                        RecordCursorStartContinuation.START);
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitReturn(@Nonnull final IReturnFragment aReturn) {
            final CompletableFuture<Object> value = aReturn.value()
                    .map(Activation.this::evaluate)
                    .orElseGet(() -> CompletableFuture.completedFuture(null));
            return finish(value, returned -> {
                result = returned;
                top = null;
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitYield(@Nonnull final IYieldFragment aYield) {
            final Environment environment = currentEnvironment();
            if (isDropping(environment)) {
                // the rest of the value case of a changed element gives no results
                advance(environment);
                return AsyncUtil.DONE;
            }
            return finish(evaluate(aYield.value()), value -> {
                // the run loop stops here, and the run for the next result continues after the yield
                final Environment advanced = advance(environment);
                streamResult = RecordCursorResult.withNextValue(RecordValues.element(value),
                        continuationAt(advanced));
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitYieldBreak(@Nonnull final IYieldBreakFragment yieldBreak) {
            final Environment environment = currentEnvironment();
            final Optional<IExpressionFragment> reason = yieldBreak.reason();
            if (reason.isEmpty()) {
                endStream(RecordCursorResult.exhausted());
                return AsyncUtil.DONE;
            }
            return finish(evaluate(reason.get()), value -> endStream(RecordCursorResult.withoutNextValue(
                    continuationAt(environment.advance()), noNextReason(Objects.requireNonNull(value)))));
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitContinue(@Nonnull final IContinueFragment aContinue) {
            final Environment environment = currentEnvironment();
            // a continue ends the value case of its consume with the next state, also from the block of an if or a
            // switch in the value case
            return finishAsync(evaluate(aContinue.value()),
                    state -> environment.owner.continueWith(Activation.this, environment, state));
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitDeclaration(@Nonnull final IStatementFragment declaration) {
            // linking rejects a declaration, since resolution drops each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }
    }

    /**
     * Evaluates an expression in the top environment. The evaluation of a child comes before the evaluation of the
     * expression, and the children are evaluated from left to right, one after the other.
     */
    private final class ExpressionVisitor implements IExpressionVisitor<CompletableFuture<Object>> {
        @Nonnull
        @Override
        public CompletableFuture<Object> visitLiteral(@Nonnull final ILiteralFragment literal) {
            return CompletableFuture.completedFuture(literalValue(literal));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitVariableReference(@Nonnull final IVariableReferenceFragment reference) {
            // linking rejects a reference by name, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitResolvedLocalReference(
                @Nonnull final IResolvedLocalReferenceFragment reference) {
            return CompletableFuture.completedFuture(read(reference));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitResolvedCaptureReference(
                @Nonnull final IResolvedCaptureReferenceFragment reference) {
            return CompletableFuture.completedFuture(captures.get(reference.index()));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
            return CompletableFuture.completedFuture(execution.program().callSite(reference));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitFunctionCall(@Nonnull final IFunctionCallFragment call) {
            return evaluate(call.callee()).thenCompose(callee -> evaluateAll(call.arguments())
                    .thenCompose(arguments -> ((FunctionValue)Objects.requireNonNull(callee))
                            .evaluate(execution, arguments)));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitFieldAccess(@Nonnull final IFieldAccessFragment access) {
            final IExpressionFragment record = access.record();
            // the record of a field access is not nullable
            return evaluate(record).thenApply(message ->
                    field(record.type(), Objects.requireNonNull(message), access.ordinal()));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitNullableFieldAccess(@Nonnull final INullableFieldAccessFragment access) {
            final IExpressionFragment record = access.record();
            return evaluate(record).thenApply(message -> message == null
                    ? null
                    : field(record.type(), message, access.ordinal()));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitSubscript(@Nonnull final ISubscriptFragment subscript) {
            return evaluate(subscript.array()).thenCompose(array -> evaluate(subscript.index())
                    .thenApply(index -> element((List<?>)Objects.requireNonNull(array),
                            (Integer)Objects.requireNonNull(index))));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitRecordConstructor(@Nonnull final IRecordConstructorFragment constructor) {
            final List<IExpressionFragment> values = constructor.fields()
                    .stream()
                    .map(IRecordConstructorFragment.Field::value)
                    .collect(ImmutableList.toImmutableList());
            return evaluateAll(values).thenApply(fieldValues -> MessageValues.record(
                    execution.program().typeRepository(),
                    execution.program().cascadesRecordType(constructor.type()), fieldValues));
        }

        /**
         * Gives the record of the fields of the parts of a concatenation: the value of each part, in order and once,
         * and then the value of a part that is one field, or the values of the fields of a part that is a record.
         */
        @Nonnull
        @Override
        public CompletableFuture<Object> visitRecordConcatenation(
                @Nonnull final IRecordConcatenationFragment concatenation) {
            final List<IRecordConcatenationFragment.Part> parts = concatenation.parts();
            final List<IExpressionFragment> values = parts.stream()
                    .map(IRecordConcatenationFragment.Part::value)
                    .collect(ImmutableList.toImmutableList());
            return evaluateAll(values).thenApply(partValues -> {
                final List<Object> fieldValues = new ArrayList<>();
                for (int i = 0; i < parts.size(); i++) {
                    final IRecordConcatenationFragment.Part part = parts.get(i);
                    final Object value = partValues.get(i);
                    if (part.addsFields()) {
                        final IType recordType = part.value().type();
                        for (int ordinal = 0; ordinal < part.fields().size(); ordinal++) {
                            fieldValues.add(field(recordType, Objects.requireNonNull(value), ordinal));
                        }
                    } else {
                        fieldValues.add(value);
                    }
                }
                return MessageValues.record(execution.program().typeRepository(),
                        execution.program().cascadesRecordType(concatenation.type()), fieldValues);
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitArrayConstructor(@Nonnull final IArrayConstructorFragment constructor) {
            // an array is the list of its elements, which accepts null
            return evaluateAll(constructor.elements()).thenApply(elements -> elements);
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitMetaConstructor(@Nonnull final IMetaConstructorFragment constructor) {
            return CompletableFuture.completedFuture(constructor.typeArgument());
        }

        /**
         * Gives the token of one member: the number of its tag, the number of the enum value in a tagged union, and
         * the identity of the member type in a regular union, see {@link UnionValue}.
         */
        @Nonnull
        @Override
        public CompletableFuture<Object> visitTagConstructor(@Nonnull final ITagConstructorFragment constructor) {
            final long tag = constructor.tag().isPresent()
                    ? constructor.tag().get().number()
                    : execution.program().typeIdentity(constructor.type().member());
            return CompletableFuture.completedFuture(new TagToken(tag));
        }

        /**
         * Gives the token of several members: the numbers of their tags, as for one member.
         */
        @Nonnull
        @Override
        public CompletableFuture<Object> visitTagsConstructor(@Nonnull final ITagsConstructorFragment constructor) {
            final ImmutableSet<Long> tags = constructor.tags().isEmpty()
                    ? ((IUnionType)constructor.type().subUnion()).memberTypes()
                            .stream()
                            .map(member -> execution.program().typeIdentity(member))
                            .collect(ImmutableSet.toImmutableSet())
                    : constructor.tags()
                            .stream()
                            .map(tag -> (long)tag.number())
                            .collect(ImmutableSet.toImmutableSet());
            return CompletableFuture.completedFuture(new TagsToken(tags));
        }

        /**
         * Gives a union value of the tag of the token and of the member value. A member value that came with a query
         * result, a record from the store, keeps it: the union value is the datum of that query result, see
         * {@link RecordValues#withComputed}.
         */
        @Nonnull
        @Override
        public CompletableFuture<Object> visitUnionConstructor(@Nonnull final IUnionConstructorFragment constructor) {
            return evaluate(constructor.token()).thenCompose(token -> evaluate(constructor.value()).thenApply(value -> {
                final UnionValue union = new UnionValue(((TagToken)Objects.requireNonNull(token)).tag(),
                        RecordValues.datum(value));
                return RecordValues.withComputed(value, union);
            }));
        }

        /**
         * Gives the member value of a union value if the union value has the tag of the token, the union value itself
         * if it has one of the tags of a token of several members, and null otherwise, also for a null union value. A
         * union value that came with a query result keeps it for a member that is a record or a union, as a record
         * does; FRL-IR values of other types never come with a query result.
         */
        @Nonnull
        @Override
        public CompletableFuture<Object> visitNarrowing(@Nonnull final INarrowingFragment narrowing) {
            return evaluate(narrowing.value()).thenCompose(value -> evaluate(narrowing.token()).thenApply(token -> {
                final Object datum = RecordValues.datum(value);
                if (datum == null) {
                    return null;
                }
                final UnionValue union = (UnionValue)datum;
                if (token instanceof TagsToken tags) {
                    return tags.contains(union.tag()) ? value : null;
                }
                if (union.tag() != ((TagToken)Objects.requireNonNull(token)).tag()) {
                    return null;
                }
                final IType member = narrowing.type();
                return member instanceof IRecordType || member instanceof IUnionType
                        ? RecordValues.withComputed(value, union.value())
                        : union.value();
            }));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitNullable(@Nonnull final INullableFragment nullable) {
            return evaluate(nullable.expression());
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitClosure(@Nonnull final IClosureFragment closure) {
            // linking rejects a closure without captures, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
            return CompletableFuture.completedFuture(new ClosureValue(closure, captureValues(closure.captures())));
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitStreamBlock(@Nonnull final IStreamBlockFragment streamBlock) {
            // linking rejects a stream block without captures, since resolution replaces each one
            throw new IllegalStateException("the interpreter runs only resolved programs");
        }

        @Nonnull
        @Override
        public CompletableFuture<Object> visitResolvedStreamBlock(
                @Nonnull final IResolvedStreamBlockFragment streamBlock) {
            // the value of a stream block runs nothing: each consume of the stream runs the block for a new cursor
            return CompletableFuture.completedFuture(
                    new StreamBlockValue(streamBlock, captureValues(streamBlock.captures())));
        }
    }

    /**
     * One run of one block at one position: the statements of the block, the index of the next statement, the slots
     * of the variables of the block, the environment of the enclosing block, and the owner, which decides what happens
     * when the block ends. All environments of one run of a block share its slots. The variables that the construct of
     * the block binds are in the first slots, and the variables of the {@code let}s follow, see {@link SlotLayout}.
     */
    private static final class Environment {
        @Nullable
        private final Environment parent;
        @Nonnull
        private final List<IStatementFragment> statements;
        private final int next;
        @Nonnull
        private final Object[] slots;
        /**
         * The inputs of the statements of the run of the block that read vars, by the index of the statement, see
         * {@link Activation#record}; {@code null} for a statement without inputs. All environments of one run of a
         * block share them, as they share the slots.
         */
        @Nonnull
        private final Object[][] inputs;
        @Nonnull
        private final Owner owner;
        /**
         * The slot of the first {@code let} of the block, which follows the variables that the construct binds.
         */
        private final int firstLetSlot;
        /**
         * The number of {@code let}s of the block before the next statement.
         */
        private final int letCount;

        private Environment(@Nullable final Environment parent, @Nonnull final List<IStatementFragment> statements,
                            final int next, @Nonnull final Object[] slots, @Nonnull final Object[][] inputs,
                            @Nonnull final Owner owner, final int firstLetSlot, final int letCount) {
            this.parent = parent;
            this.statements = statements;
            this.next = next;
            this.slots = slots;
            this.inputs = inputs;
            this.owner = owner;
            this.firstLetSlot = firstLetSlot;
            this.letCount = letCount;
        }

        private int nextLetSlot() {
            return firstLetSlot + letCount;
        }

        @Nonnull
        private Environment advance() {
            return new Environment(parent, statements, next + 1, slots, inputs, owner, firstLetSlot, letCount);
        }

        @Nonnull
        private Environment advanceAfterLet() {
            return new Environment(parent, statements, next + 1, slots, inputs, owner, firstLetSlot, letCount + 1);
        }

        /**
         * Returns this environment with an earlier statement as the next one, which is not a {@code let} or a var: a
         * while loop, which evaluates its condition again after a run of its body.
         */
        @Nonnull
        private Environment withNext(final int newNext) {
            return new Environment(parent, statements, newNext, slots, inputs, owner, firstLetSlot, letCount);
        }

        /**
         * Returns the environment that is as many parents away as the depth of a reference says.
         */
        @Nonnull
        private Environment at(final int depth) {
            Environment environment = this;
            for (int i = 0; i < depth; i++) {
                environment = Objects.requireNonNull(environment.parent);
            }
            return environment;
        }
    }

    /**
     * Returns whether a continuation can hold the element of a consume, see {@link StreamBlockContinuation}: whether
     * the value case can give a result at a position before its end. A result comes from a yield, or from a yield
     * break with a reason. The position after it is at the end of the value case if the statement is the last one of
     * the case, or the last one of a block of an if, an if let, or a switch whose statement is at the end of the case.
     * A result in a for loop, in a while loop, or in a consume is always before the end, because the loop or the
     * consume continues.
     *
     * @param consume the consume
     * @return {@code true} if a continuation can hold the element of the consume
     */
    static boolean holdsElement(@Nonnull final IResolvedConsumeFragment consume) {
        return canStopBeforeEnd(consume.valueCase().statements(), true);
    }

    /**
     * Returns whether statements can give a result at a position before the end of the value case that they are in.
     *
     * @param isAtEnd whether the end of the statements is the end of the value case
     */
    private static boolean canStopBeforeEnd(@Nonnull final List<IStatementFragment> statements,
                                            final boolean isAtEnd) {
        for (int i = 0; i < statements.size(); i++) {
            final IStatementFragment statement = statements.get(i);
            final boolean isLast = isAtEnd && i == statements.size() - 1;
            if (isStop(statement) ? !isLast : canStopBeforeEndIn(statement, isLast)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether the blocks of a statement of control flow can give a result at a position before the end of the
     * value case that the statement is in.
     *
     * @param isLast whether the statement is at the end of the value case
     */
    private static boolean canStopBeforeEndIn(@Nonnull final IStatementFragment statement, final boolean isLast) {
        if (!(statement instanceof IControlFlowFragment controlFlow)) {
            return false;
        }
        // a for loop, a while loop, and a consume continue after a result in their blocks
        final boolean continues = statement instanceof IResolvedForFragment || statement instanceof IWhileFragment
                || statement instanceof IResolvedConsumeFragment;
        return controlFlow.blocks()
                .stream()
                .anyMatch(block -> canStopBeforeEnd(block.statements(), isLast && !continues));
    }

    /**
     * Returns whether a statement gives a result of the stream block: a yield, or a yield break with a reason. A yield
     * break without a reason ends the stream, so no continuation follows it.
     */
    private static boolean isStop(@Nonnull final IStatementFragment statement) {
        return statement instanceof IYieldFragment
                || statement instanceof IYieldBreakFragment yieldBreak && yieldBreak.reason().isPresent();
    }

    /**
     * The continuation of a result of a stream block: the position of the run right after the yield or the yield
     * break that gave the result. The position is an environment, so it holds the whole chain of the run, with the
     * variables and with the state of each consume of the chain. Environments are immutable, so the continuation stays
     * valid after the cursor has moved on, as a continuation of the record layer must. The slots of the vars change
     * with each assignment, so the continuation copies the slots of the path when it is created.
     *
     * <p>The byte form is an FDB tuple, which the first call of {@link #toBytes} computes, so a continuation that no
     * one asks for costs nothing. The continuations of the inputs give their bytes then too. The tuple holds the hash
     * code of the stream block, the index of the next statement of the body of the stream block, the tuple of the vars
     * of the body, see {@link VarData}, and one nested tuple for each block on the path from the body to the position,
     * see {@link FrameKind}. A block at its end ends as soon as the run continues, so the tuple holds what comes after
     * it instead:</p>
     * <ul>
     *     <li>after a block of an if, an if let, or a switch, and after an end case: the parent block;</li>
     *     <li>after an iteration of a for loop: the next iteration, or the parent block after the last one;</li>
     *     <li>after a run of the body of a while loop: the parent block at the while loop, which evaluates its
     *     condition again;</li>
     *     <li>after a value case or a stopped case: the pull of the next result of the consume.</li>
     * </ul>
     * So a continuation holds the element of a value case only where the run still needs it. Linking checks that such
     * an element has a tuple form, see {@link Activation#holdsElement}.
     */
    private static final class StreamBlockContinuation implements RecordCursorContinuation {
        /**
         * The path of the run, from the body of the stream block to the top environment after the statement that gave
         * the result.
         */
        @Nonnull
        private final List<Environment> path;
        /**
         * The slots of each environment of the path when the continuation was created. The slot of a var changes with
         * each assignment, so the continuation copies the slots.
         */
        @Nonnull
        private final List<Object[]> slots;
        private final int streamBlockHash;
        /**
         * The program of the stream block, whose types the tuple form of a state needs, see {@link TupleValues}.
         */
        @Nonnull
        private final ExecutableProgram program;
        @Nonnull
        private final Supplier<ByteString> bytes = Suppliers.memoize(this::encode);

        private StreamBlockContinuation(@Nonnull final Environment position, final int streamBlockHash,
                                        @Nonnull final ExecutableProgram program) {
            final List<Environment> environments = new ArrayList<>();
            for (Environment environment = position; environment != null; environment = environment.parent) {
                environments.add(environment);
            }
            Collections.reverse(environments);
            this.path = environments;
            this.slots = new ArrayList<>(environments.size());
            for (final Environment environment : environments) {
                slots.add(environment.slots.clone());
            }
            this.streamBlockHash = streamBlockHash;
            this.program = program;
        }

        @Nonnull
        @Override
        public byte[] toBytes() {
            return bytes.get().toByteArray();
        }

        @Nonnull
        @Override
        public ByteString toByteString() {
            return bytes.get();
        }

        @Override
        public boolean isEnd() {
            return false;
        }

        @Nonnull
        private ByteString encode() {
            final int[] nexts = new int[path.size()];
            for (int i = 0; i < path.size(); i++) {
                nexts[i] = path.get(i).next;
            }
            // the blocks at their end end as soon as the run continues; the first owner that does not continue in the
            // parent block gives the last frame
            int last = path.size() - 1;
            Tuple lastFrame = null;
            while (last > 0 && nexts[last] == path.get(last).statements.size()) {
                final Owner owner = path.get(last).owner;
                // the next iteration and the pull start a new run of the block, which has no vars yet
                if (owner instanceof Loop loop && loop.index() + 1 < loop.elements().size()) {
                    lastFrame = Tuple.from(FrameKind.LOOP.ordinal(), 0, loop.index() + 1, VarData.NONE);
                    break;
                }
                if (owner instanceof ConsumeCase consumeCase && consumeCase.kind() != CaseKind.END) {
                    lastFrame = Tuple.from(FrameKind.PULL.ordinal(), state(consumeCase),
                            consumeCase.after().toBytes(), VarData.NONE);
                    break;
                }
                if (owner instanceof WhileLoop whileLoop) {
                    // the parent continues at the while loop, which evaluates its condition again
                    nexts[last - 1] = whileLoop.whileIndex();
                }
                last--;
            }
            final List<Object> items = new ArrayList<>(path.size() + 2);
            items.add(streamBlockHash);
            items.add(nexts[0]);
            // the run continues at the position of the last block, unless a frame of a new run of a block replaces it
            final int lastBlock = lastFrame == null ? last : -1;
            items.add(vars(0, nexts[0], lastBlock == 0));
            for (int i = 1; i < last; i++) {
                items.add(frame(i, nexts[i], false));
            }
            if (last > 0) {
                items.add(lastFrame == null ? frame(last, nexts[last], true) : lastFrame);
            }
            return ByteString.copyFrom(Tuple.fromList(items).pack());
        }

        /**
         * Returns the tuple of the vars of a block on the path, see {@link VarData}.
         */
        @Nonnull
        private Tuple vars(final int index, final int next, final boolean isLast) {
            return VarData.encode(path.get(index), next, isLast, slots.get(index), program);
        }

        /**
         * Returns the nested tuple of a block on the path that the run is in, which ends with the tuple of its vars.
         */
        @Nonnull
        private Tuple frame(final int index, final int next, final boolean isLast) {
            final Environment environment = path.get(index);
            final Tuple vars = vars(index, next, isLast);
            final Owner owner = environment.owner;
            if (owner instanceof Branch branch) {
                return Tuple.from(FrameKind.BRANCH.ordinal(), next, branch.blockIndex(), vars);
            }
            if (owner instanceof Loop loop) {
                return Tuple.from(FrameKind.LOOP.ordinal(), next, loop.index(), vars);
            }
            if (owner instanceof WhileLoop) {
                return Tuple.from(FrameKind.WHILE.ordinal(), next, vars);
            }
            final ConsumeCase consumeCase = (ConsumeCase)owner;
            final IResolvedConsumeFragment consume = consumeCase.consume();
            switch (consumeCase.kind()) {
                case VALUE:
                    // the element is the variable of the case after the state
                    final Object element = TupleValues.encode(consume.elementType(),
                            environment.slots[consume.initialState().isPresent() ? 1 : 0], program);
                    return consume.isGuarded()
                            ? Tuple.from(FrameKind.VALUE_CASE.ordinal(), next, state(consumeCase),
                                    consumeCase.after().toBytes(), element,
                                    Objects.requireNonNull(consumeCase.before()).toBytes(), consumeCase.isDropping(),
                                    vars)
                            : Tuple.from(FrameKind.VALUE_CASE.ordinal(), next, state(consumeCase),
                                    consumeCase.after().toBytes(), element, vars);
                case END:
                    return Tuple.from(FrameKind.END_CASE.ordinal(), next, state(consumeCase), vars);
                default:
                    // the reason is the variable of the case after the state
                    final Object reason = environment.slots[consume.initialState().isPresent() ? 1 : 0];
                    return Tuple.from(FrameKind.STOPPED_CASE.ordinal(), next, state(consumeCase),
                            consumeCase.after().toBytes(), ((Descriptors.EnumValueDescriptor)reason).getNumber(),
                            vars);
            }
        }

        /**
         * Returns the tuple form of the state of a consume, or {@code null} if the consume has no state.
         */
        @Nullable
        private Object state(@Nonnull final ConsumeCase consumeCase) {
            final Optional<IType> stateType = consumeCase.consume().stateType();
            return stateType.isEmpty() ? null : TupleValues.encode(stateType.get(), consumeCase.state(), program);
        }
    }

    /**
     * The kinds of the nested tuples in the byte form of a continuation, one for each block on the path, see
     * {@link StreamBlockContinuation}. A tuple starts with the number of its kind, which is the ordinal, so the order of
     * the constants is part of the byte form. The tuple of a block that the run is in then gives the index of the next
     * statement of the block, and its last item is the tuple of the vars of the block, see {@link VarData}.
     */
    private enum FrameKind {
        /**
         * A block of an if, an if let, or a switch: then the index of the block in the blocks of its statement.
         */
        BRANCH,
        /**
         * An iteration of a for loop: then the index of the element.
         */
        LOOP,
        /**
         * The value case of a consume: then the state, the continuation of the input after the element, and the tuple
         * form of the element. A guarded consume then also has the continuation of the input before the element, and
         * whether the rest of the case gives no results, see {@link IConsumeFragment#isGuarded()}.
         */
        VALUE_CASE,
        /**
         * The end case of a consume: then the state.
         */
        END_CASE,
        /**
         * The stopped case of a consume: then the state, the continuation of the stop, and the number of the reason.
         */
        STOPPED_CASE,
        /**
         * The pull of the next result of a consume, after its value case or its stopped case: the state, and the
         * continuation of the input after the last result. It has no index of a next statement, and it is always the
         * last tuple.
         */
        PULL,
        /**
         * A run of the body of a while loop: then the index of the next statement of the body.
         */
        WHILE
    }

    /**
     * The case of a consume that an environment runs.
     */
    private enum CaseKind {
        VALUE,
        END,
        STOPPED
    }

    /**
     * The owner of an environment: what happens when its block ends.
     */
    private sealed interface Owner permits Body, StreamBody, Branch, Loop, WhileLoop, ConsumeCase {
        /**
         * Ends the block of an environment of this owner, and decides which environment is the top then. The end of a
         * case of a consume pulls the next result of its stream, so it can wait.
         *
         * @param activation the activation of the environment
         * @param environment the environment, whose block has run its last statement
         * @return a future that completes once the top is decided
         */
        @Nonnull
        CompletableFuture<Void> end(@Nonnull Activation activation, @Nonnull Environment environment);

        /**
         * Returns the index of the statement whose value is the value of the block. Only the body of an activation of a
         * program or a closure has one.
         *
         * @return the index of the statement, or -1 if the block has no value
         */
        default int valueIndex() {
            return -1;
        }

        /**
         * Ends the block of an environment of this owner at a continue, which ends the value case of its consume with
         * the next state. Only the value case of a consume, and the block of an if, an if let, or a case of a switch in
         * it, can have a continue.
         *
         * @param activation the activation of the environment
         * @param environment the environment of the continue, or of a block around it
         * @param state the state for the next element of the stream of the consume
         * @return a future that completes once the top is decided
         */
        @Nonnull
        default CompletableFuture<Void> continueWith(@Nonnull final Activation activation,
                                                     @Nonnull final Environment environment,
                                                     @Nullable final Object state) {
            throw new IllegalStateException("a continue must be in the value case of a consume");
        }

        /**
         * Leaves the loop of an environment of this owner at a break. Only the body of a while loop or a for loop, the
         * value case of a consume, and the block of an if, an if let, or a case of a switch in them, can have a break.
         *
         * @param activation the activation of the environment
         * @param environment the environment of the break, or of a block around it
         * @return a future that completes once the top is decided
         */
        @Nonnull
        default CompletableFuture<Void> breakLoop(@Nonnull final Activation activation,
                                                  @Nonnull final Environment environment) {
            throw new IllegalStateException("a break must be in a loop");
        }

        /**
         * Ends the current run of the body of the loop of an environment of this owner at a continue without a value,
         * as the end of the body does.
         *
         * @param activation the activation of the environment
         * @param environment the environment of the continue, or of a block around it
         * @return a future that completes once the top is decided
         */
        @Nonnull
        default CompletableFuture<Void> continueLoop(@Nonnull final Activation activation,
                                                     @Nonnull final Environment environment) {
            throw new IllegalStateException("a continue without a value must be in a loop");
        }
    }

    /**
     * The first block of an activation of a program or a closure. When it ends, the activation ends.
     *
     * @param valueIndex the index of the statement whose value is the value of the body, or -1 if it has none
     */
    private record Body(int valueIndex) implements Owner {
        @Nonnull
        @Override
        public CompletableFuture<Void> end(@Nonnull final Activation activation,
                                           @Nonnull final Environment environment) {
            // a body has no parent, so its end ends the activation
            activation.top = null;
            return AsyncUtil.DONE;
        }
    }

    /**
     * The block of an activation of a stream block. When it ends, the stream ends.
     */
    private enum StreamBody implements Owner {
        INSTANCE;

        @Nonnull
        @Override
        public CompletableFuture<Void> end(@Nonnull final Activation activation,
                                           @Nonnull final Environment environment) {
            activation.endStream(RecordCursorResult.exhausted());
            return AsyncUtil.DONE;
        }
    }

    /**
     * A block of an if, of an if let, or of a case of a switch. When it ends, the run continues in the parent.
     *
     * @param blockIndex the index of the block in the blocks of its statement, which a continuation holds
     */
    private record Branch(int blockIndex) implements Owner {
        @Nonnull
        @Override
        public CompletableFuture<Void> end(@Nonnull final Activation activation,
                                           @Nonnull final Environment environment) {
            activation.top = environment.parent;
            return AsyncUtil.DONE;
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> continueWith(@Nonnull final Activation activation,
                                                    @Nonnull final Environment environment,
                                                    @Nullable final Object state) {
            // a continue in the block ends the block, and then the value case that the block is in
            final Environment parent = Objects.requireNonNull(environment.parent);
            return parent.owner.continueWith(activation, parent, state);
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> breakLoop(@Nonnull final Activation activation,
                                                 @Nonnull final Environment environment) {
            // a break in the block ends the block, and then leaves the loop that the block is in
            final Environment parent = Objects.requireNonNull(environment.parent);
            return parent.owner.breakLoop(activation, parent);
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> continueLoop(@Nonnull final Activation activation,
                                                    @Nonnull final Environment environment) {
            final Environment parent = Objects.requireNonNull(environment.parent);
            return parent.owner.continueLoop(activation, parent);
        }
    }

    /**
     * One iteration of a for loop. When it ends, the next iteration runs, with the same parent, or the run continues
     * in the parent after the last element.
     *
     * @param elements the elements of the array
     * @param index the position of the element of this iteration
     */
    private record Loop(@Nonnull List<?> elements, int index) implements Owner {
        @Nonnull
        @Override
        public CompletableFuture<Void> end(@Nonnull final Activation activation,
                                           @Nonnull final Environment environment) {
            final int nextIndex = index + 1;
            if (nextIndex < elements.size()) {
                // the next iteration runs the same block, so it has as many slots as this one
                activation.push(environment.parent, environment.statements, environment.slots.length,
                        Collections.singletonList(elements.get(nextIndex)), new Loop(elements, nextIndex));
            } else {
                activation.top = environment.parent;
            }
            return AsyncUtil.DONE;
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> breakLoop(@Nonnull final Activation activation,
                                                 @Nonnull final Environment environment) {
            activation.top = environment.parent;
            return AsyncUtil.DONE;
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> continueLoop(@Nonnull final Activation activation,
                                                    @Nonnull final Environment environment) {
            return end(activation, environment);
        }
    }

    /**
     * One run of the body of a while loop. When it ends, the run continues at the while loop, which evaluates its
     * condition again. The parent of the body is the environment after the loop, so a break continues there.
     *
     * @param whileIndex the index of the while loop in the block of the parent
     */
    private record WhileLoop(int whileIndex) implements Owner {
        @Nonnull
        @Override
        public CompletableFuture<Void> end(@Nonnull final Activation activation,
                                           @Nonnull final Environment environment) {
            activation.top = Objects.requireNonNull(environment.parent).withNext(whileIndex);
            return AsyncUtil.DONE;
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> breakLoop(@Nonnull final Activation activation,
                                                 @Nonnull final Environment environment) {
            activation.top = environment.parent;
            return AsyncUtil.DONE;
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> continueLoop(@Nonnull final Activation activation,
                                                    @Nonnull final Environment environment) {
            return end(activation, environment);
        }
    }

    /**
     * A case of a consume, for one result of its stream. When the value case ends, or the stopped case after a resume,
     * the consume pulls the next result, with the same state. A continue in the value case gives the next state
     * instead. When the end case ends, the loop is left. The stopped case cannot end in a run, because it ends with a
     * yield break on every path.
     *
     * @param consume the consume, which is also the key of the cursor of its stream, see {@link #openCursors}
     * @param kind the case
     * @param state the state of the consume, which the case binds; {@code null} if the consume has none
     * @param before the continuation of the input before the element of the value case of a guarded consume, from
     *        which a resume reads the element again; {@code null} for the other cases and for a consume that is not
     *        guarded
     * @param after the continuation of the result that the case runs for, from which a resume pulls the next result
     * @param isDropping whether the rest of the value case gives no results, because the element changed since the
     *        continuation that the run resumed from, see {@link IConsumeFragment#isGuarded()}
     */
    private record ConsumeCase(@Nonnull IResolvedConsumeFragment consume, @Nonnull CaseKind kind,
                               @Nullable Object state, @Nullable RecordCursorContinuation before,
                               @Nonnull RecordCursorContinuation after, boolean isDropping) implements Owner {
        @Nonnull
        @Override
        public CompletableFuture<Void> end(@Nonnull final Activation activation,
                                           @Nonnull final Environment environment) {
            final Environment parent = Objects.requireNonNull(environment.parent);
            if (kind == CaseKind.END) {
                activation.leaveLoop(parent, consume);
                return AsyncUtil.DONE;
            }
            return activation.pull(parent, consume, state, after);
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> continueWith(@Nonnull final Activation activation,
                                                    @Nonnull final Environment environment,
                                                    @Nullable final Object nextState) {
            return activation.pull(Objects.requireNonNull(environment.parent), consume, nextState, after);
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> breakLoop(@Nonnull final Activation activation,
                                                 @Nonnull final Environment environment) {
            // the loop is left without the end case, and the cursor of the stream is closed
            activation.leaveLoop(Objects.requireNonNull(environment.parent), consume);
            return AsyncUtil.DONE;
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> continueLoop(@Nonnull final Activation activation,
                                                    @Nonnull final Environment environment) {
            // a consume without a state pulls the next result with the same state, as at the end of the value case
            return end(activation, environment);
        }
    }
}
