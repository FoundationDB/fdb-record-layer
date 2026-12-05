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
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionVisitor;
import com.apple.foundationdb.record.ir.fragments.IFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IResolvedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedCaptureReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedClosureFragment;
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
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * One run of one body: of the program, or of a closure for one call. An activation holds the top of a chain of
 * environments, see {@link Environment}: the top environment is the position of the run, and the chain holds the
 * variables. It also holds the captures of the closure, which a lookup reads after the chain.
 *
 * <p>The run loop executes the statements of the top environment one at a time, with a visitor of statements, see
 * {@link StatementVisitor}. The method of each kind of statement has two parts. Part 1 evaluates the expression of the
 * statement, which gives a future, because a call of an extern function can wait. Part 2 finishes the statement with
 * the value: a {@code let} writes its slot, an {@code if} chooses a block, and so on. If the future is complete, part
 * 2 runs at once. Otherwise part 2 runs as a callback on the future, so no thread waits, and the top environment stays
 * at the statement until the callback runs. The loop then continues once the statement is finished.</p>
 *
 * <p>Environments are immutable: a step creates a new environment, with the next position, instead of changing the
 * old one. So a reference to the top environment is a snapshot of the whole position. Only the slots of one run of a
 * block are shared by the environments of that run, and each slot is written once, before any statement can read
 * it.</p>
 */
final class Activation {
    @Nonnull
    private final Execution execution;
    /**
     * The values of the captures of the closure, or no values for the program. The list accepts {@code null}.
     */
    @Nonnull
    private final List<Object> captures;
    @Nonnull
    private final StatementVisitor statementVisitor = new StatementVisitor();
    @Nonnull
    private final ExpressionVisitor expressionVisitor = new ExpressionVisitor();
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

    private Activation(@Nonnull final Execution execution, @Nonnull final List<Object> captures) {
        this.execution = execution;
        this.captures = captures;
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
        final Activation activation = new Activation(execution, Collections.emptyList());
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
        final Activation activation = new Activation(execution, captures);
        activation.push(null, closure.body(), arguments, new Body(valueIndex));
        return activation;
    }

    /**
     * Runs the activation, and turns an exception of the run into a failed future, so that a caller always gets a
     * future.
     *
     * @return a future of the value of the run
     */
    @Nonnull
    CompletableFuture<Object> start() {
        try {
            return run();
        } catch (final RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * The run loop: runs statements until the run ends, or until a statement has to wait for a future.
     */
    @Nonnull
    private CompletableFuture<Object> run() {
        while (top != null) {
            final Environment environment = top;
            if (environment.next == environment.statements.size()) {
                environment.owner.end(this, environment);
                continue;
            }
            final CompletableFuture<Void> finished = environment.statements.get(environment.next)
                    .accept(statementVisitor);
            if (!finished.isDone() || finished.isCompletedExceptionally()) {
                return finished.thenCompose(ignored -> run());
            }
        }
        return CompletableFuture.completedFuture(result);
    }

    /**
     * Runs part 2 of a statement with the value of part 1: at once if the value is there, and as a callback on the
     * future otherwise.
     *
     * @return a future that completes once the statement is finished
     */
    @Nonnull
    private static CompletableFuture<Void> finish(@Nonnull final CompletableFuture<Object> value,
                                                  @Nonnull final Consumer<Object> part2) {
        if (value.isDone() && !value.isCompletedExceptionally()) {
            part2.accept(value.getNow(null));
            return AsyncUtil.DONE;
        }
        return value.thenAccept(part2);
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
        top = new Environment(parent, statements, 0, slots, owner, boundValues.size(), 0);
    }

    /**
     * Pushes a new environment for a block of an if, an else, or a case of a switch, whose construct binds no
     * variables.
     */
    private void pushBranch(@Nonnull final Environment parent, @Nonnull final IBlockFragment block) {
        push(parent, resolved(block), Collections.emptyList(), Branch.INSTANCE);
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
     * Creates the value of a closure, with copies of the values of its captures.
     */
    @Nonnull
    private ClosureValue closureValue(@Nonnull final IResolvedClosureFragment closure) {
        final List<IResolvedReferenceFragment> references = closure.captures();
        final List<Object> values = new ArrayList<>(references.size());
        for (final IResolvedReferenceFragment reference : references) {
            // a reference reads a variable and does not wait, so its future is complete
            values.add(evaluate(reference).getNow(null));
        }
        return new ClosureValue(closure, Collections.unmodifiableList(values));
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
        public CompletableFuture<Void> visitAssignment(@Nonnull final IAssignmentFragment assignment) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(assignment.expression()), value -> {
                environment.slots[environment.nextLetSlot()] = value;
                top = environment.advanceAfterLet();
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitIf(@Nonnull final IIfFragment anIf) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(anIf.condition()), value -> {
                final Environment advanced = advance(environment);
                if (Boolean.TRUE.equals(value)) {
                    pushBranch(advanced, anIf.thenBlock());
                } else {
                    anIf.elseBlock().ifPresent(elseBlock -> pushBranch(advanced, elseBlock));
                }
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitIfLet(@Nonnull final IIfLetFragment ifLet) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(ifLet.value()), value -> {
                final Environment advanced = advance(environment);
                if (value != null) {
                    push(advanced, resolved(ifLet.thenBlock()), Collections.singletonList(value), Branch.INSTANCE);
                } else {
                    ifLet.elseBlock().ifPresent(elseBlock -> pushBranch(advanced, elseBlock));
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
                aSwitch.cases()
                        .stream()
                        .filter(aCase -> aCase.values().stream().anyMatch(caseValue -> caseValue.number() == number))
                        .findFirst()
                        .map(ISwitchFragment.Case::body)
                        .or(aSwitch::defaultBlock)
                        .ifPresent(block -> pushBranch(advanced, block));
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitFor(@Nonnull final IForFragment loop) {
            final Environment environment = currentEnvironment();
            return finish(evaluate(loop.sequence()), value -> {
                final Environment advanced = advance(environment);
                final List<?> elements = (List<?>)Objects.requireNonNull(value);
                if (!elements.isEmpty()) {
                    push(advanced, resolved(loop.body()), Collections.singletonList(elements.get(0)),
                            new Loop(elements, 0));
                }
            });
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitConsume(@Nonnull final IConsumeFragment consume) {
            throw streamBlockStatement();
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
            throw streamBlockStatement();
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitYieldBreak(@Nonnull final IYieldBreakFragment yieldBreak) {
            throw streamBlockStatement();
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitContinue(@Nonnull final IContinueFragment aContinue) {
            throw streamBlockStatement();
        }

        @Nonnull
        @Override
        public CompletableFuture<Void> visitDeclaration(@Nonnull final IStatementFragment declaration) {
            // a declaration does not run
            advance(currentEnvironment());
            return AsyncUtil.DONE;
        }

        @Nonnull
        private IllegalStateException streamBlockStatement() {
            // a consume, a yield, a yield break, and a continue are statements of stream blocks
            return new IllegalStateException("the interpreter cannot run the statements of stream blocks yet");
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
            return CompletableFuture.completedFuture(closureValue(closure));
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
            throw new IllegalStateException("the interpreter cannot run stream blocks yet");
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
                            final int next, @Nonnull final Object[] slots, @Nonnull final Owner owner,
                            final int firstLetSlot, final int letCount) {
            this.parent = parent;
            this.statements = statements;
            this.next = next;
            this.slots = slots;
            this.owner = owner;
            this.firstLetSlot = firstLetSlot;
            this.letCount = letCount;
        }

        private int nextLetSlot() {
            return firstLetSlot + letCount;
        }

        @Nonnull
        private Environment advance() {
            return new Environment(parent, statements, next + 1, slots, owner, firstLetSlot, letCount);
        }

        @Nonnull
        private Environment advanceAfterLet() {
            return new Environment(parent, statements, next + 1, slots, owner, firstLetSlot, letCount + 1);
        }
    }

    /**
     * The owner of an environment: what happens when its block ends.
     */
    private sealed interface Owner permits Body, Branch, Loop {
        /**
         * Ends the block of an environment of this owner, and decides which environment is the top then.
         *
         * @param activation the activation of the environment
         * @param environment the environment, whose block has run its last statement
         */
        void end(@Nonnull Activation activation, @Nonnull Environment environment);

        /**
         * Returns the index of the statement whose value is the value of the block. Only the body of an activation has
         * one.
         *
         * @return the index of the statement, or -1 if the block has no value
         */
        default int valueIndex() {
            return -1;
        }
    }

    /**
     * The first block of an activation. When it ends, the activation ends.
     *
     * @param valueIndex the index of the statement whose value is the value of the body, or -1 if it has none
     */
    private record Body(int valueIndex) implements Owner {
        @Override
        public void end(@Nonnull final Activation activation, @Nonnull final Environment environment) {
            // a body has no parent, so its end ends the activation
            activation.top = null;
        }
    }

    /**
     * A block of an if, of an if let, or of a case of a switch. When it ends, the run continues in the parent.
     */
    private enum Branch implements Owner {
        INSTANCE;

        @Override
        public void end(@Nonnull final Activation activation, @Nonnull final Environment environment) {
            activation.top = environment.parent;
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
        @Override
        public void end(@Nonnull final Activation activation, @Nonnull final Environment environment) {
            final int nextIndex = index + 1;
            if (nextIndex < elements.size()) {
                // the next iteration runs the same block, so it has as many slots as this one
                activation.push(environment.parent, environment.statements, environment.slots.length,
                        Collections.singletonList(elements.get(nextIndex)), new Loop(elements, nextIndex));
            } else {
                activation.top = environment.parent;
            }
        }
    }
}
