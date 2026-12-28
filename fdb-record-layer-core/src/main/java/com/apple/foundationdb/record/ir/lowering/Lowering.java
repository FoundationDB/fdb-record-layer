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
import com.apple.foundationdb.record.ir.FrlIrOptions;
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
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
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
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IMetaType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ParserHelpers;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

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
 *     <li>At a reference to the function, it puts the kept closure, with the type arguments of the reference in place
 *     of the type parameters of the function, see {@link TypeSubstitution}. So a call of the function becomes a call
 *     of the closure, and a reference that is a value becomes the closure. If the closure is closed, it uses no
 *     variable outside of it, and if the type arguments contain no type parameter, the closure is the value of a
 *     {@code let} before the statement of the program that refers to the function with these type arguments first,
 *     and each such reference becomes a reference to the variable of the {@code let}, see
 *     {@link #hoistedReference}. Otherwise, the reference becomes a copy of the closure.</li>
 * </ol>
 * FRL-IR has no forward references, so the pass reaches every definition before its references. A function of the
 * library is not in the program, so the pass lowers it at its first reference. A file of the library has only
 * declarations, so the body of the function uses no variable outside of it. A template instance has no definition in
 * the statements either, so the pass also lowers it at its first reference. A reference to an extern function stays
 * as it is.
 *
 * <p>A template instance can refer to itself, directly or through other functions, as {@code q} for {@code int} in
 * {@code overloaded func q<A>(_ x: A) { variant<T> <T?> -> int { if let v = x { return q(v) } return 0 } }} does,
 * since an {@code int} is an {@code int?}. Lowering inlines each call, so it cannot lower such a recursion before
 * FRL-IR has real calls: a reference to a function whose lowering has not ended fails, and the message names the
 * functions of the recursion, see {@link #RECURSION_START}.</p>
 *
 * <p>The pass also checks the inlining depth, see {@link FrlIrOptions#maxInliningDepth()}. At each reference to a
 * function that FRL-IR defines, it counts the functions of the deepest chain of references below the reference: the
 * function, a function that its body refers to, and so on, see {@link #checkInliningDepth}. A chain longer than the
 * limit fails, and the message names the first functions of the chain.</p>
 *
 * <p>The new names keep the copies correct: a copy can be in a scope where a variable hides a written name of the
 * body, but no variable has the new name of another one. Resolution then gives each new name its address. Lowering
 * keeps the declarations, also the function definitions, which no reference refers to any more; they do not run.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class Lowering extends FragmentRewriter {
    /**
     * The start of the message of the exception if a function refers to itself, directly or through other functions.
     * The names of the functions of the recursion follow it, and then {@link #RECURSION_END}.
     */
    @Nonnull
    static final String RECURSION_START = "the recursion ";
    /**
     * The end of the message of the exception if a function refers to itself, see {@link #RECURSION_START}.
     */
    @Nonnull
    static final String RECURSION_END = " cannot be lowered: lowering inlines each call, and FRL-IR has no real calls "
            + "yet";
    /**
     * The start of the message of the exception if the inlined calls are nested deeper than the limit, see
     * {@link FrlIrOptions#maxInliningDepth()}. The limit follows it, then {@link #INLINING_LIMIT_END}, and then the
     * first functions of the chain.
     */
    @Nonnull
    static final String INLINING_LIMIT_START = "the inlined calls are nested more than ";
    /**
     * The end of the message of the exception if the inlined calls are nested deeper than the limit, see
     * {@link #INLINING_LIMIT_START}.
     */
    @Nonnull
    static final String INLINING_LIMIT_END = " levels deep, and lowering inlines each call, since FRL-IR has no real "
            + "calls yet: ";
    /**
     * The number of the functions at the start of the chain that the message of the limit of the inlining depth names.
     */
    private static final int INLINING_LIMIT_SHOWN = 4;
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
    /**
     * Whether the closure of each function definition that the pass has lowered is closed: it uses no variable outside
     * of it, see {@link FunctionFrame}. Only a closed closure can be the value of a {@code let} at the top of the
     * program, see {@link #hoistedReference}.
     */
    @Nonnull
    private final Map<IFunctionDefinitionFragment, Boolean> closed = new IdentityHashMap<>();
    /**
     * The functions whose lowering has started and not ended, outermost first, with their names for a message, see
     * {@link #closureOf}. As {@link #closures}, the pass compares the definitions by identity.
     */
    @Nonnull
    private final List<Unfinished> unfinished = new ArrayList<>();
    /**
     * The deepest chain of references in the body of each function that the pass has lowered, by the definition: the
     * names of the functions, outermost first, as {@link #nameOf} gives them, see {@link #checkInliningDepth}. As
     * {@link #closures}, the map compares the definitions by identity.
     */
    @Nonnull
    private final Map<IFunctionDefinitionFragment, ImmutableList<String>> chains = new IdentityHashMap<>();
    /**
     * The functions whose bodies the pass is lowering, the innermost first.
     */
    @Nonnull
    private Deque<FunctionFrame> frames = new ArrayDeque<>();
    /**
     * The reference to the variable of the {@code let} of each closed function definition, by the definition and the
     * type arguments, see {@link #hoistedReference}.
     */
    @Nonnull
    private final Map<IFunctionDefinitionFragment, Map<List<IType>, IVariableReferenceFragment>> hoisted =
            new IdentityHashMap<>();
    /**
     * The names of the variables of these {@code let}s.
     */
    @Nonnull
    private final Set<String> hoistedNames = new HashSet<>();
    /**
     * The {@code let}s of closed functions that the current statement of the program needs and that no statement
     * before it has, in the order in which the pass made them, see {@link #lowerProgram}.
     */
    @Nonnull
    private final List<IStatementFragment> pendingLets = new ArrayList<>();
    /**
     * The program that the pass lowers, whose table of definitions has the definition of each function that a
     * reference names by its identity, see {@link IProgramFragment#definitions()}.
     */
    @Nonnull
    private final IProgramFragment program;
    /**
     * The options of the compiler, of which the pass reads the limit of the inlining depth.
     */
    @Nonnull
    private final FrlIrOptions options;

    private Lowering(@Nonnull final IProgramFragment program, @Nonnull final FrlIrOptions options) {
        this.program = program;
        this.options = options;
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
        return lower(program, FrlIrOptions.DEFAULT);
    }

    /**
     * Lowers a program, with all of its steps, with the given options of the compiler, see
     * {@link #lower(IProgramFragment)}.
     *
     * @param program the program as checking gives it
     * @param options the options of the compiler, of which lowering reads the limit of the inlining depth
     * @return the lowered program
     * @throws IllegalArgumentException if the program holds resolved fragments, if a function refers to itself, or if
     *         the inlined calls are nested deeper than the limit
     */
    @Nonnull
    public static IProgramFragment lower(@Nonnull final IProgramFragment program,
                                         @Nonnull final FrlIrOptions options) {
        return UnusedLets.drop(CopyLets.substitute(Inlining.inline(lowerWithoutInlining(program, options))));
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
        return lowerWithoutInlining(program, FrlIrOptions.DEFAULT);
    }

    /**
     * Lowers a program with the first two steps only, with the given options of the compiler, see
     * {@link #lowerWithoutInlining(IProgramFragment)}.
     *
     * @param program the program as checking gives it
     * @param options the options of the compiler, of which lowering reads the limit of the inlining depth
     * @return the program with new names for its variables, without references to functions that FRL-IR defines, and
     *         with each call as the whole expression of a statement
     * @throws IllegalArgumentException if the program holds resolved fragments, if a function refers to itself, or if
     *         the inlined calls would be nested deeper than the limit
     */
    @Nonnull
    public static IProgramFragment lowerWithoutInlining(@Nonnull final IProgramFragment program,
                                                        @Nonnull final FrlIrOptions options) {
        return Linearization.linearize(replaceFunctions(program, options));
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
        return replaceFunctions(program, FrlIrOptions.DEFAULT);
    }

    /**
     * Runs the first step of lowering only, with the given options of the compiler, see
     * {@link #replaceFunctions(IProgramFragment)}.
     *
     * @param program the program as checking gives it
     * @param options the options of the compiler, of which lowering reads the limit of the inlining depth
     * @return the program with new names for its variables and without references to functions that FRL-IR defines
     */
    @Nonnull
    static IProgramFragment replaceFunctions(@Nonnull final IProgramFragment program,
                                             @Nonnull final FrlIrOptions options) {
        return new Lowering(program, options).lowerProgram(program);
    }

    /**
     * Lowers the statements of a program. Before each statement, it puts the {@code let}s of the closed functions that
     * the statement refers to for the first time, see {@link #hoistedReference}. A closure of such a {@code let} can
     * refer to the variables of other such {@code let}s; the pass makes these first, so they come before it.
     */
    @Nonnull
    private IProgramFragment lowerProgram(@Nonnull final IProgramFragment program) {
        enterScope();
        final ImmutableList.Builder<IStatementFragment> statements = ImmutableList.builder();
        for (final IStatementFragment statement : program.statements()) {
            final IStatementFragment lowered = rewriteStatement(statement);
            statements.addAll(pendingLets);
            pendingLets.clear();
            statements.add(lowered);
        }
        exitScope();
        return rebuildProgram(program, statements.build());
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
     * variables in scope at its definition, so the pass lowers the function here, also a function of a module and a
     * variant of an overloaded function.
     */
    @Nonnull
    @Override
    protected IStatementFragment rewriteDeclaration(@Nonnull final IStatementFragment declaration) {
        if (declaration instanceof IFunctionDefinitionFragment definition) {
            lowerFunction(definition, nameOf(definition));
        } else if (declaration instanceof IModuleBlockFragment moduleBlock) {
            moduleBlock.members().forEach(this::rewriteDeclaration);
        } else if (declaration instanceof IOverloadedFunctionBlockFragment block) {
            block.variants().forEach(this::rewriteDeclaration);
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
        final Optional<IFunctionDefinitionFragment> referenced = definitionOf(reference);
        if (referenced.isEmpty()) {
            return reference;
        }
        final IFunctionDefinitionFragment definition = referenced.get();
        final String name = nameOf(reference);
        final IClosureFragment closure = closureOf(definition, name);
        checkInliningDepth(definition, name);
        final boolean isClosed = Objects.requireNonNull(closed.get(definition));
        if (isClosed && reference.typeArguments().stream().noneMatch(Lowering::hasTypeParameter)) {
            return hoistedReference(definition, reference.typeArguments(), closure);
        }
        if (!isClosed) {
            // the copy uses variables outside of each function around the reference
            frames.forEach(frame -> frame.isClosed = false);
        }
        return TypeSubstitution.of(definition.typeParameters(), reference.typeArguments()).rewriteExpression(closure);
    }

    /**
     * Returns the definition of the function that a reference refers to: from the table of definitions of the program
     * for a reference by identity, see {@link IProgramFragment#definition}, and the fragment of the reference for each
     * other reference to a function that FRL-IR defines. A reference to an extern function has no definition. A
     * reference to a template refers to a template instance by its identity, see {@code IFunctionTemplateFragment}.
     */
    @Nonnull
    private Optional<IFunctionDefinitionFragment> definitionOf(@Nonnull final IFunctionReferenceFragment reference) {
        if (reference.identity().isPresent()) {
            return Optional.of(program.definition(reference.identity().get()));
        }
        return reference.function()
                .filter(IFunctionDefinitionFragment.class::isInstance)
                .map(IFunctionDefinitionFragment.class::cast);
    }

    /**
     * Returns the reference to the variable of the {@code let} of a closed function with concrete type arguments. The
     * value of the {@code let} is the closure of the function with the type arguments in place of the type
     * parameters. The pass makes one such {@code let} for each function and list of type arguments, and puts it before
     * the statement of the program that refers to them first, see {@link #lowerProgram}. The closure uses no variable
     * of the program, so the {@code let} is in scope at each reference. Inlining then copies the closure into each
     * call that it can inline, see {@link Inlining}, and {@link UnusedLets} drops the {@code let} if no reference
     * remains. The calls that stay, such as a call of a closure that returns before its last statement, share the one
     * closure.
     *
     * <p>The name of the variable is the name of the function, {@code #fn}, and a hash of the function and the type
     * arguments in hexadecimal, so the same program gets the same names. Lowering gives other variables the name,
     * {@code #}, and a decimal number, and a written name has no {@code #}, so no other variable has such a name.</p>
     */
    @Nonnull
    private IVariableReferenceFragment hoistedReference(@Nonnull final IFunctionDefinitionFragment definition,
                                                        @Nonnull final List<IType> typeArguments,
                                                        @Nonnull final IClosureFragment closure) {
        final Map<List<IType>, IVariableReferenceFragment> byTypeArguments =
                hoisted.computeIfAbsent(definition, ignored -> new HashMap<>());
        final IVariableReferenceFragment known = byTypeArguments.get(typeArguments);
        if (known != null) {
            return known;
        }
        final IExpressionFragment value =
                TypeSubstitution.of(definition.typeParameters(), typeArguments).rewriteExpression(closure);
        final String hash = Integer.toHexString(Objects.hash(definition, typeArguments));
        String name = definition.name() + "#fn" + hash;
        for (int index = 2; hoistedNames.contains(name); index++) {
            // equal hashes of different functions or type arguments
            name = definition.name() + "#fn" + hash + "x" + index;
        }
        hoistedNames.add(name);
        pendingLets.add(new ILetFragment(name, value.type(), value));
        final IVariableReferenceFragment variable = new IVariableReferenceFragment(name, value.type());
        byTypeArguments.put(ImmutableList.copyOf(typeArguments), variable);
        return variable;
    }

    /**
     * Returns whether a type contains a type parameter, as the type arguments of a reference in a generic body can.
     */
    private static boolean hasTypeParameter(@Nonnull final IType type) {
        if (type instanceof IGenericType) {
            return true;
        }
        if (type instanceof IArrayType arrayType) {
            return hasTypeParameter(arrayType.elementType());
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().anyMatch(field -> hasTypeParameter(field.type()));
        }
        if (type instanceof IFunctionType functionType) {
            return functionType.parameterTypes().stream().anyMatch(Lowering::hasTypeParameter)
                    || hasTypeParameter(functionType.resultType());
        }
        if (type instanceof IStreamType streamType) {
            return hasTypeParameter(streamType.elementType());
        }
        if (type instanceof IMetaType metaType) {
            return hasTypeParameter(metaType.type());
        }
        return IGenericType.hasTypeParameter(type);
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
     * the pass has not reached is a function of the library or a template instance, which it lowers now, without the
     * scopes of the program. A function whose lowering has not ended is part of a recursion: its body refers to itself,
     * directly or through other functions. Lowering inlines each call, so it cannot lower a recursion before FRL-IR has
     * real calls.
     *
     * @param name the name of the function for a message, see {@link #nameOf}
     * @throws IllegalArgumentException if the lowering of the function has not ended
     */
    @Nonnull
    private IClosureFragment closureOf(@Nonnull final IFunctionDefinitionFragment definition,
                                       @Nonnull final String name) {
        final IClosureFragment closure = closures.get(definition);
        if (closure != null) {
            return closure;
        }
        for (int i = 0; i < unfinished.size(); i++) {
            if (unfinished.get(i).definition() == definition) {
                final List<String> recursion = new ArrayList<>();
                unfinished.subList(i, unfinished.size()).forEach(started -> recursion.add(started.name()));
                recursion.add(name);
                throw new IllegalArgumentException(RECURSION_START + String.join(" calls ", recursion)
                        + RECURSION_END);
            }
        }
        final Deque<Map<String, String>> programScopes = scopes;
        final Deque<FunctionFrame> programFrames = frames;
        scopes = new ArrayDeque<>();
        frames = new ArrayDeque<>();
        final IClosureFragment lowered = lowerFunction(definition, name);
        scopes = programScopes;
        frames = programFrames;
        return lowered;
    }

    /**
     * Lowers a function in the scopes of the current position, and keeps its closure: the parameters, with their new
     * names, the result type, and the lowered body of the function.
     *
     * @param name the name of the function for a message, see {@link #nameOf}
     */
    @Nonnull
    private IClosureFragment lowerFunction(@Nonnull final IFunctionDefinitionFragment definition,
                                           @Nonnull final String name) {
        unfinished.add(new Unfinished(definition, name));
        final FunctionFrame frame = new FunctionFrame(scopes.size(), name);
        frames.push(frame);
        enterScope();
        final ImmutableList.Builder<IClosureFragment.Parameter> parameters = ImmutableList.builder();
        for (final IFunctionDefinitionFragment.Parameter parameter : definition.parameters()) {
            parameters.add(new IClosureFragment.Parameter(declare(parameter.name()), parameter.type()));
        }
        final IBlockFragment body = lowerBlock(definition.body());
        exitScope();
        frames.pop();
        unfinished.remove(unfinished.size() - 1);
        chains.put(definition, frame.deepest);
        final IClosureFragment closure = new IClosureFragment(parameters.build(), definition.resultType(), body);
        closures.put(definition, closure);
        closed.put(definition, frame.isClosed);
        return closure;
    }

    /**
     * Checks the inlining depth below a reference to a function, and keeps the chain of the reference for the function
     * whose body has the reference, see {@link #chains}. Inlining puts the body of the function in place of the call,
     * and the bodies of the functions that the body refers to in place of their calls, and so on. So the chain of the
     * reference is the name of the function, followed by the deepest chain in its body, and its length is the
     * inlining depth of the calls in the body of the last function of the chain. Inlining leaves a few calls as calls,
     * such as a call of a closure that returns before its last statement, so the length is an upper bound of the
     * inlining depth. Lowering counts it here, where a reference becomes a closure, because this is where a real call
     * can take the place of the closure, once FRL-IR has real calls.
     *
     * @param name the name of the function for a message, see {@link #nameOf}
     * @throws IllegalArgumentException if the chain is longer than the limit of the inlining depth, see
     *         {@link FrlIrOptions#maxInliningDepth()}
     */
    private void checkInliningDepth(@Nonnull final IFunctionDefinitionFragment definition,
                                    @Nonnull final String name) {
        final ImmutableList<String> chain = ImmutableList.<String>builder()
                .add(name)
                .addAll(Objects.requireNonNull(chains.get(definition)))
                .build();
        final FunctionFrame frame = frames.peek();
        final int limit = options.maxInliningDepth();
        if (chain.size() > limit) {
            // the message starts with the function whose body has the reference, if there is one
            final List<String> calls = new ArrayList<>();
            if (frame != null) {
                calls.add(frame.name);
            }
            calls.addAll(chain);
            final String shown = String.join(" calls ", calls.subList(0, Math.min(INLINING_LIMIT_SHOWN, calls.size())));
            throw new IllegalArgumentException(INLINING_LIMIT_START + limit + INLINING_LIMIT_END
                    + (calls.size() > INLINING_LIMIT_SHOWN ? shown + " calls …" : shown));
        }
        if (frame != null && chain.size() > frame.deepest.size()) {
            frame.deepest = chain;
        }
    }

    /**
     * Returns the name of the function that a reference refers to, for a message: the full name, see
     * {@link IFunctionFragment#fullName(String, List)}, for a template instance with the type arguments, as in
     * {@code same(_:_:) for int}, and for a variant with its key, where a reference writes type arguments, as in
     * {@code h<bigint>(_:)}. The variants of an overloaded function have the same full name, so only the key tells them
     * apart.
     */
    @Nonnull
    private static String nameOf(@Nonnull final IFunctionReferenceFragment reference) {
        final Optional<IFunctionIdentityFragment> identity = reference.identity();
        if (identity.isEmpty()) {
            return IFunctionFragment.fullName(reference.name(), IFunctionFragment.labels(reference.parameters()));
        }
        if (identity.get().isInstance()) {
            return identity.get().fullName() + " for " + typeList(identity.get().typeArguments());
        }
        return variantName(identity.get().name(), identity.get().key(), identity.get().labels());
    }

    /**
     * Returns the name of a function where it is defined, for a message, as {@link #nameOf(IFunctionReferenceFragment)}
     * names it at a reference: the full name, and for a variant also its key.
     */
    @Nonnull
    private static String nameOf(@Nonnull final IFunctionDefinitionFragment definition) {
        return variantName(definition.name(), definition.variant()
                .map(IOverloadedFunctionFragment.Variant::typeArguments)
                .orElse(ImmutableList.of()), IFunctionFragment.labels(definition.parameters()));
    }

    /**
     * Returns the full name of a function with the key of a variant between the name and the labels, as a reference
     * with type arguments writes it, {@code h<bigint>(_:)}, or the full name alone without a key.
     */
    @Nonnull
    private static String variantName(@Nonnull final String name, @Nonnull final List<IType> key,
                                      @Nonnull final List<String> labels) {
        final String fullName = IFunctionFragment.fullName(name, labels);
        if (key.isEmpty()) {
            return fullName;
        }
        final String writtenName = ParserHelpers.writeName(name);
        return writtenName + "<" + typeList(key) + ">" + fullName.substring(writtenName.length());
    }

    @Nonnull
    private static String typeList(@Nonnull final List<IType> types) {
        return types.stream().map(IType::toString).collect(Collectors.joining(", "));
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
        int depth = scopes.size();
        for (final Map<String, String> scope : scopes) {
            depth--;
            final String newName = scope.get(name);
            if (newName != null) {
                // a variable of a scope outside of a function makes the closure of that function not closed
                for (final FunctionFrame frame : frames) {
                    if (depth < frame.entryDepth) {
                        frame.isClosed = false;
                    }
                }
                return newName;
            }
        }
        throw new IllegalArgumentException("a reference must name a variable in scope");
    }

    /**
     * A function whose lowering has started and not ended, see {@link #unfinished}.
     *
     * @param definition the definition of the function
     * @param name the name of the function for a message, see {@link #nameOf}
     */
    private record Unfinished(@Nonnull IFunctionDefinitionFragment definition, @Nonnull String name) {
    }

    /**
     * A function whose body the pass is lowering. Its closure is closed if each name in it names a variable of the
     * function, of the scopes of its parameters and its body, or the variable of the {@code let} of a closed function,
     * see {@link #hoistedReference}. A name of a variable in a scope outside of it, and a copy of the closure of a
     * function that is not closed, make it not closed.
     */
    private static final class FunctionFrame {
        /**
         * The number of scopes outside of the function: the scopes of the function are at this depth or deeper.
         */
        private final int entryDepth;
        private boolean isClosed = true;
        /**
         * The name of the function, as {@link #nameOf} gives it.
         */
        @Nonnull
        private final String name;
        /**
         * The deepest chain of references in the body of the function, see {@link #chains}.
         */
        @Nonnull
        private ImmutableList<String> deepest = ImmutableList.of();

        private FunctionFrame(final int entryDepth, @Nonnull final String name) {
            this.entryDepth = entryDepth;
            this.name = name;
        }
    }
}
