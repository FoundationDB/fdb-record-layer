/*
 * Lowering.java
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

package com.apple.foundationdb.record.ir.lowering;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedVarFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedForFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * Lowering, the phase of compilation after checking and loading. It replaces each reference to a function that FRL-IR
 * defines with a closure of the function, so that the program calls only extern functions and closures. It has five
 * steps:
 * <ol>
 *     <li>This class replaces the references, see below.</li>
 *     <li>{@link Linearization} gives each call a statement of its own.</li>
 *     <li>{@link Inlining} replaces each call of a closure expression with the statements of the closure where it
 *     can.</li>
 *     <li>{@link CopyLets} gives each reference to the variable of a {@code let} whose value is a variable the name
 *     of that variable.</li>
 *     <li>{@link UnusedLets} drops the {@code let}s that nothing names any more, if their values have no effect.</li>
 * </ol>
 * One pass in the order of the text does the first step:
 * <ol>
 *     <li>It gives each variable a new name that no other variable has: the written name, {@code #}, and the number
 *     of the variable among the variables of that name, in the order of the text, for example {@code x#2}. A written
 *     name cannot contain {@code #}. A reference gets the new name of the variable that it names.</li>
 *     <li>At a function definition, it lowers the body of the function in the scope of the definition. So a reference
 *     in the body to a variable outside of the function gets the new name of that variable. The result is a closure
 *     with the parameters, the result type, and the lowered body of the function, which the pass keeps.</li>
 *     <li>At a reference to the function, it puts a copy of the kept closure, with the type arguments of the
 *     reference in place of the type parameters of the function, see {@link TypeSubstitution}. So a call of the
 *     function becomes a call of the closure, and a reference that is a value becomes the closure.</li>
 * </ol>
 * FRL-IR has no forward references, so the pass reaches every definition before its references. A function of the
 * library is not in the program, so the pass lowers it at its first reference. A file of the library has only
 * declarations, so the body of the function uses no variable outside of it. A reference to an extern function stays
 * as it is.
 *
 * <p>The new names keep the copies correct: a copy can be in a scope where a variable hides a written name of the
 * body, but no variable has the new name of another one. Resolution then gives each new name its address. Lowering
 * keeps the declarations, also the function definitions, which no reference refers to any more; they do not run.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class Lowering extends FragmentRewriter {
    /**
     * The new names of the variables in scope, by their written names, with the innermost scope first.
     */
    @Nonnull
    private Deque<Map<String, String>> scopes = new ArrayDeque<>();
    /**
     * The number of variables so far of each written name.
     */
    @Nonnull
    private final Map<String, Integer> counts = new HashMap<>();
    /**
     * The closure of each function definition that the pass has lowered, by the definition. Two definitions can be
     * equal and still use different variables outside of them, so the map compares the definitions by identity.
     */
    @Nonnull
    private final Map<IFunctionDefinitionFragment, IClosureFragment> closures = new IdentityHashMap<>();

    private Lowering() {
    }

    /**
     * Lowers a program, with all of its steps.
     *
     * @param program the program as checking gives it
     * @return the program with new names for its variables, without references to functions that FRL-IR defines,
     *         with the statements of the closures that can be inlined in place of their calls, and without the
     *         {@code let}s that only copy a variable or create a closure that nothing names
     * @throws IllegalArgumentException if the program holds resolved fragments
     */
    @Nonnull
    public static IProgramFragment lower(@Nonnull final IProgramFragment program) {
        return UnusedLets.drop(CopyLets.substitute(Inlining.inline(lowerWithoutInlining(program))));
    }

    /**
     * Lowers a program with the first two steps only, so that each call of a function that FRL-IR defines stays a
     * call of a closure. A run of the program gives the same results as a run of the fully lowered program, which a
     * test can compare.
     *
     * @param program the program as checking gives it
     * @return the program with new names for its variables, without references to functions that FRL-IR defines, and
     *         with each call as the whole expression of a statement
     * @throws IllegalArgumentException if the program holds resolved fragments
     */
    @Nonnull
    public static IProgramFragment lowerWithoutInlining(@Nonnull final IProgramFragment program) {
        return Linearization.linearize(replaceFunctions(program));
    }

    /**
     * Runs the first step of lowering only: the new names, and the closures in place of the references to functions
     * that FRL-IR defines.
     *
     * @param program the program as checking gives it
     * @return the program with new names for its variables and without references to functions that FRL-IR defines
     */
    @Nonnull
    static IProgramFragment replaceFunctions(@Nonnull final IProgramFragment program) {
        return new Lowering().lowerProgram(program);
    }

    @Nonnull
    private IProgramFragment lowerProgram(@Nonnull final IProgramFragment program) {
        enterScope();
        final List<IStatementFragment> statements = rewriteStatements(program.statements());
        exitScope();
        return rebuildProgram(program, statements);
    }

    /**
     * Lowers a block of an if, of an else, of a case of a switch, or of a stream block, in a scope of its own. Their
     * constructs bind no variables.
     */
    @Nonnull
    @Override
    public IBlockFragment rewriteBlock(@Nonnull final IBlockFragment block) {
        enterScope();
        final IBlockFragment lowered = lowerBlock(block);
        exitScope();
        return lowered;
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteLet(@Nonnull final ILetFragment let) {
        // the variable is in scope from the next statement on, so the expression cannot name it
        final IExpressionFragment expression = rewriteExpression(let.expression());
        return new ILetFragment(declare(let.name()), let.type(), expression);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteVar(@Nonnull final IVarFragment var) {
        // the variable is in scope from the next statement on, as the variable of a let is
        final IExpressionFragment expression = rewriteExpression(var.expression());
        return new IVarFragment(declare(var.name()), var.type(), expression);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteAssignment(@Nonnull final IAssignmentFragment assignment) {
        final IExpressionFragment expression = rewriteExpression(assignment.expression());
        return new IAssignmentFragment(newNameOf(assignment.name()), assignment.type(), expression);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteIfLet(@Nonnull final IIfLetFragment ifLet) {
        final IExpressionFragment value = rewriteExpression(ifLet.value());
        enterScope();
        final String variable = declare(ifLet.variable());
        final IBlockFragment thenBlock = lowerBlock(ifLet.thenBlock());
        exitScope();
        final IBlockFragment elseBlock = ifLet.elseBlock().map(this::rewriteBlock).orElse(null);
        return new IIfLetFragment(variable, value, thenBlock, elseBlock);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteFor(@Nonnull final IForFragment loop) {
        final IExpressionFragment sequence = rewriteExpression(loop.sequence());
        enterScope();
        final String variable = declare(loop.variable());
        final IBlockFragment body = lowerBlock(loop.body());
        exitScope();
        return new IForFragment(variable, sequence, body);
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteConsume(@Nonnull final IConsumeFragment consume) {
        final IExpressionFragment stream = rewriteExpression(consume.stream());
        // the state has one new name in all cases, and its initial value is outside of the cases, so it cannot name
        // the state
        IConsumeFragment.State state = null;
        if (consume.state().isPresent()) {
            final IConsumeFragment.State checkedState = consume.state().get();
            final String name = newName(checkedState.name());
            state = new IConsumeFragment.State(name, checkedState.type(),
                    rewriteExpression(checkedState.initialValue()));
        }
        final IConsumeFragment.Case valueCase = lowerCase(consume, consume.valueCase(), state);
        final IConsumeFragment.Case endCase = consume.endCase().isPresent()
                ? lowerCase(consume, consume.endCase().get(), state)
                : null;
        final IConsumeFragment.Case stoppedCase = lowerCase(consume, consume.stoppedCase(), state);
        return new IConsumeFragment(stream, state, valueCase, endCase, stoppedCase, consume.isGuarded());
    }

    /**
     * Lowers a declaration. A declaration does not run, so it stays as it is. But the closure of a function uses the
     * variables in scope at its definition, so the pass lowers the function here, also a function of a module.
     */
    @Nonnull
    @Override
    protected IStatementFragment rewriteDeclaration(@Nonnull final IStatementFragment declaration) {
        if (declaration instanceof IFunctionDefinitionFragment definition) {
            lowerFunction(definition);
        } else if (declaration instanceof IModuleBlockFragment moduleBlock) {
            for (final IStatementFragment member : moduleBlock.members()) {
                if (member instanceof IFunctionDefinitionFragment definition) {
                    lowerFunction(definition);
                }
            }
        }
        return declaration;
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
        return new IVariableReferenceFragment(newNameOf(reference.name()), reference.type());
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteResolvedReference(@Nonnull final IResolvedReferenceFragment reference) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedLet(@Nonnull final IResolvedLetFragment let) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedVar(@Nonnull final IResolvedVarFragment var) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedAssignment(@Nonnull final IResolvedAssignmentFragment assignment) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedIfLet(@Nonnull final IResolvedIfLetFragment ifLet) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedFor(@Nonnull final IResolvedForFragment loop) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    @Nonnull
    @Override
    protected IStatementFragment rewriteResolvedConsume(@Nonnull final IResolvedConsumeFragment consume) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    /**
     * Replaces a reference to a function that FRL-IR defines with the closure of the function, with the type arguments
     * of the reference in place of the type parameters of the function. A reference to an extern function stays.
     */
    @Nonnull
    @Override
    protected IExpressionFragment rewriteFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
        // checking replaces each reference to a template with a reference to its instance, see
        // IFunctionTemplateFragment
        Preconditions.checkArgument(!(reference.function() instanceof IFunctionTemplateFragment),
                "a reference to a template must refer to an instance of the template");
        if (!(reference.function() instanceof IFunctionDefinitionFragment definition)) {
            return reference;
        }
        return TypeSubstitution.of(definition.typeParameters(), reference.typeArguments())
                .rewriteExpression(closureOf(definition));
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteClosure(@Nonnull final IClosureFragment closure) {
        enterScope();
        final ImmutableList<IClosureFragment.Parameter> parameters = declareParameters(closure.parameters());
        final IBlockFragment body = lowerBlock(closure.body());
        exitScope();
        return new IClosureFragment(parameters, closure.resultType(), body);
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    @Nonnull
    @Override
    protected IExpressionFragment rewriteResolvedStreamBlock(@Nonnull final IResolvedStreamBlockFragment streamBlock) {
        throw new IllegalArgumentException("lowering comes before resolution, so a program has no resolved fragments");
    }

    /**
     * Lowers a case of a consume, in a scope of its own: the state of the consume, with its new name, and the binding
     * of the case are in scope in the block of the case.
     */
    @Nonnull
    private IConsumeFragment.Case lowerCase(@Nonnull final IConsumeFragment consume,
                                            @Nonnull final IConsumeFragment.Case aCase,
                                            @Nullable final IConsumeFragment.State state) {
        enterScope();
        if (state != null) {
            scopes.element().put(consume.state().orElseThrow().name(), state.name());
        }
        String binding = null;
        if (aCase.binding().isPresent()) {
            binding = declare(aCase.binding().get());
        }
        final IBlockFragment body = lowerBlock(aCase.body());
        exitScope();
        return new IConsumeFragment.Case(binding, body);
    }

    /**
     * Returns the closure of a function. The pass lowers a function of the program at its definition. A function that
     * the pass has not reached is a function of the library, which it lowers now, without the scopes of the program.
     */
    @Nonnull
    private IClosureFragment closureOf(@Nonnull final IFunctionDefinitionFragment definition) {
        final IClosureFragment closure = closures.get(definition);
        if (closure != null) {
            return closure;
        }
        final Deque<Map<String, String>> programScopes = scopes;
        scopes = new ArrayDeque<>();
        final IClosureFragment lowered = lowerFunction(definition);
        scopes = programScopes;
        return lowered;
    }

    /**
     * Lowers a function in the scopes of the current position, and keeps its closure: the parameters, with their new
     * names, the result type, and the lowered body of the function.
     */
    @Nonnull
    private IClosureFragment lowerFunction(@Nonnull final IFunctionDefinitionFragment definition) {
        enterScope();
        final ImmutableList.Builder<IClosureFragment.Parameter> parameters = ImmutableList.builder();
        for (final IFunctionDefinitionFragment.Parameter parameter : definition.parameters()) {
            parameters.add(new IClosureFragment.Parameter(declare(parameter.name()), parameter.type()));
        }
        final IBlockFragment body = lowerBlock(definition.body());
        exitScope();
        final IClosureFragment closure = new IClosureFragment(parameters.build(), definition.resultType(), body);
        closures.put(definition, closure);
        return closure;
    }

    @Nonnull
    private ImmutableList<IClosureFragment.Parameter> declareParameters(
            @Nonnull final List<IClosureFragment.Parameter> parameters) {
        final ImmutableList.Builder<IClosureFragment.Parameter> declared = ImmutableList.builder();
        for (final IClosureFragment.Parameter parameter : parameters) {
            declared.add(new IClosureFragment.Parameter(declare(parameter.name()), parameter.type()));
        }
        return declared.build();
    }

    /**
     * Lowers the statements of a block in the current scope, which the construct of the block has entered.
     */
    @Nonnull
    private IBlockFragment lowerBlock(@Nonnull final IBlockFragment block) {
        return rebuildBlock(block, rewriteStatements(block.statements()));
    }

    private void enterScope() {
        scopes.push(new HashMap<>());
    }

    private void exitScope() {
        scopes.pop();
    }

    /**
     * Declares a variable in the current scope, and returns its new name.
     */
    @Nonnull
    private String declare(@Nonnull final String name) {
        final String newName = newName(name);
        scopes.element().put(name, newName);
        return newName;
    }

    /**
     * Returns the next new name for a written name.
     */
    @Nonnull
    private String newName(@Nonnull final String name) {
        return name + "#" + counts.merge(name, 1, Integer::sum);
    }

    /**
     * Returns the new name of the variable that a written name names at the current position: the newest variable of
     * that name in the innermost scope that has one.
     */
    @Nonnull
    private String newNameOf(@Nonnull final String name) {
        for (final Map<String, String> scope : scopes) {
            final String newName = scope.get(name);
            if (newName != null) {
                return newName;
            }
        }
        throw new IllegalArgumentException("a reference must name a variable in scope");
    }
}
