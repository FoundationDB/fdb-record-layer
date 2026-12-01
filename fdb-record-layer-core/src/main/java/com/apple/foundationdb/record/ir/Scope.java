/*
 * Scope.java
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

package com.apple.foundationdb.record.ir;

import com.apple.foundationdb.record.ir.fragments.IExternType;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IOperatorFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITypeAliasFragment;
import com.apple.foundationdb.record.ir.fragments.ITypeDeclarationFragment;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Maps;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * What is in effect at a point of an FRL-IR program: the type parameters, the extern types, the type aliases, the
 * variables, and the functions that the enclosing constructs declare, the package of the program, the inference that
 * types the expressions there, and the element type of the stream that a yield there adds to. Scopes form a stack.
 * Each scope refers to the scope that encloses it, a lookup searches from the innermost scope outward, so an inner
 * declaration hides an outer one of the same name, and leaving a construct returns to the enclosing scope, which drops
 * what the construct declared.
 *
 * <p>Type parameters, extern types, and type aliases are types and the others are values, and the two have separate
 * namespaces. Within each namespace, a scope declares a name only once. The one exception is an overloaded function:
 * its variants have its name, and they are declared after it in the same scope, see
 * {@link OverloadedFunctionBinding}. A type parameter must not hide a type parameter of an enclosing function: type
 * parameters compare by name, so the two would be the same type. An extern type refers to its declaration, and a type
 * alias stands for its type, so either can hide another type without that ambiguity.</p>
 *
 * <p>Symbolic operators have a namespace of their own. An {@code @infix} or a {@code @prefix} annotation declares its
 * operator in the scope of the annotated function, a scope declares an operator once at most, and an inner declaration
 * of an operator hides an outer one, as for names.</p>
 *
 * <p>The outermost scope holds the operators of the program, see {@link OperatorBinding}. Each operator has tables of
 * its members: types, values, and symbolic operators. The scope of an operator, see {@link #enterOperator}, declares
 * into these tables, and a lookup in it searches them first, so a member is in scope there by its simple name. The
 * tables outlive the scope: a later scope of the same operator sees the members that are declared before it. Outside
 * the operator, a qualified name names a member: a type, see {@link #lookupType(List)}, and in an expression a
 * function, see {@link OperatorBinding#memberFunction}.</p>
 *
 * <p>Operators have a namespace of their own, but at the top level of a program, an operator and a type, a function,
 * or a variable cannot have the same name, so that a name there has one meaning. The outermost scope checks this in
 * both orders of declaration. In the other scopes, a type, a function, or a variable can have the name of an operator,
 * and so can a member of an operator. A type does not hide an operator: the first part of a qualified type name is
 * never a type, because a type has no members.</p>
 *
 * <p>An import adds names to the outermost scope, as a declaration of the top level does, see {@link #importMember},
 * {@link #importAllMembers}, and {@link #importOperator}. It adds the bindings that the operator holds, so a reference
 * through an import refers to the member itself. The imported names follow the rules for the names of the top level:
 * each is new in its namespace, and none is the name of an operator. An import can give an operator another name,
 * which names the operator in a qualified name, but only the own name of the operator names it after the name of the
 * package and in a declaration, see {@link #lookupDeclaredOperator}.</p>
 *
 * <p>The inference of a scope types the expressions in it, see {@code TypeInference}. A statement outside closures and
 * stream blocks has a scope of its own with a new inference. The scopes of the closures and stream blocks in the
 * statement inherit that inference, so that their statements join it. The scope of a function has no inference, so that
 * the statements of its body each start their own, also inside a closure, and neither have the blocks of an if or a for
 * that starts its own, so that their statements are typed as those around the if or the for. A variable belongs to the
 * inference of the scope that declares it, since its type is a term of that inference.</p>
 *
 * <p>The scope of a stream block holds the element type of its stream, the type of every value that a yield in the
 * block adds, and the scopes of the blocks in it inherit the element type. The scopes of functions and closures have
 * none, also within a stream block: a function or a closure can be called when no stream block is running, so a yield
 * in it would add to no stream.</p>
 *
 * <p>A scope holds the type parameters themselves rather than their names, so that a reference to a type parameter
 * resolves to the type that the enclosing function declares. Likewise, a function and an extern type are held by the
 * fragment that defines or declares them, so that a reference resolves to that fragment once, where it is parsed.</p>
 */
final class Scope {

    /**
     * The message of the exception if a variant is not declared in the scope of its overloaded function, after it. An
     * operator has a scope of its own, so the message also says what that means for a member of an operator.
     */
    @Nonnull
    static final String VARIANT_PLACE = "a variant must be declared after its overloaded function, in the same scope, "
            + "so a variant of a member of an operator is a member of the same operator";

    /**
     * The message of the exception if an operator and a type, a function, or a variable at the top level of a program
     * have the same name.
     */
    @Nonnull
    private static final String OPERATOR_NAME_CLASH = "at the top level of a program, an operator and a type, a "
            + "function, or a variable cannot have the same name";

    /**
     * The message of the exception if an import names a member that its operator does not have.
     */
    @Nonnull
    private static final String IMPORT_MEMBER = "an import names a type or a function of its operator";

    @Nullable
    private final Scope enclosing;

    /**
     * The type parameters declared in this scope, by name.
     */
    @Nonnull
    private final ImmutableMap<String, IGenericType> typeParameters;

    /**
     * The inference that types the expressions in this scope, or {@code null} where no statement is being inferred: in
     * the scope of a program, of a function, of a block of a function, and of a block of an if or a for that has an
     * inference of its own.
     */
    @Nullable
    private final TypeInference inference;

    /**
     * Whether this is the scope of a statement. What a statement declares is visible after the statement, so the scope
     * of a statement declares into the enclosing scope.
     */
    private final boolean isStatement;

    /**
     * The element type of the stream of the stream block that this scope is in, which a yield here adds to, or
     * {@code null} if this scope is in no stream block, or in a function or a closure within one.
     */
    @Nullable
    private final TypeInference.Term yieldElementType;

    /**
     * The function or the closure that a return in this scope leaves, or {@code null} if no return can be here: at the
     * top level of a program, and in a stream block, which a yield break ends.
     */
    @Nullable
    private final ReturnTarget returnTarget;

    /**
     * The extern types and the type aliases declared in this scope, by name: an extern type as the type of its
     * declaration, and an alias as the type it stands for. Like {@link #values}, they are declared while the statements
     * of the scope are inferred. In the scope of an operator, they are the types of the operator.
     */
    @Nonnull
    private final Map<String, IType> namedTypes;

    /**
     * The variables and functions declared in this scope, by name. They are declared while the statements of the scope
     * are inferred, so, like the named types and the package, they are mutable parts of a scope. In the scope of an
     * operator, they are the functions of the operator.
     */
    @Nonnull
    private final Map<String, Binding> values;

    /**
     * The symbolic operators declared in this scope, each with the function that it calls. Like {@link #values}, they
     * are declared while the statements of the scope are inferred. In the scope of an operator, they are the symbolic
     * operators of the functions of the operator.
     */
    @Nonnull
    private final Map<SymbolicOperator, CalleeBinding> symbolicOperators;

    /**
     * The operator whose members this scope declares, or {@code null} if this is not the scope of an operator.
     */
    @Nullable
    private final OperatorBinding operatorBinding;

    /**
     * The operators of the program, by name, held by the outermost scope.
     */
    @Nonnull
    private final Map<String, OperatorBinding> operators = new LinkedHashMap<>();

    /**
     * The other names that imports give operators of the program, held by the outermost scope:
     * {@code import com.apple.scan as s} gives the operator {@code scan} the name {@code s}.
     */
    @Nonnull
    private final Map<String, OperatorBinding> operatorAliases = new LinkedHashMap<>();

    /**
     * The package that the program belongs to, held by the outermost scope, or {@code null} if the program has not
     * named one. Its first statement does that, so the package is known before anything is declared in it.
     */
    @Nullable
    private IPackageStatementFragment packageStatement;

    private Scope(@Nullable final Scope enclosing, @Nonnull final ImmutableMap<String, IGenericType> typeParameters,
                  @Nullable final TypeInference inference, final boolean isStatement,
                  @Nullable final TypeInference.Term yieldElementType, @Nullable final ReturnTarget returnTarget,
                  @Nullable final OperatorBinding operatorBinding) {
        this.enclosing = enclosing;
        this.typeParameters = typeParameters;
        this.inference = inference;
        this.isStatement = isStatement;
        this.yieldElementType = yieldElementType;
        this.returnTarget = returnTarget;
        this.operatorBinding = operatorBinding;
        if (operatorBinding == null) {
            this.namedTypes = new LinkedHashMap<>();
            this.values = new LinkedHashMap<>();
            this.symbolicOperators = new EnumMap<>(SymbolicOperator.class);
        } else {
            this.namedTypes = operatorBinding.namedTypes;
            this.values = operatorBinding.values;
            this.symbolicOperators = operatorBinding.symbolicOperators;
        }
    }

    /**
     * Returns the outermost scope, the scope of the statements of a program.
     *
     * @return a new scope that is enclosed by no other scope
     */
    @Nonnull
    static Scope root() {
        return new Scope(null, ImmutableMap.of(), null, false, null, null, null);
    }

    /**
     * Returns the scope of a function definition or declaration nested in this one. It declares the type parameters of
     * the function and has no inference, so the statements of the function's body are each typed on their own.
     *
     * @param newTypeParameters the type parameters of the function; their names must be distinct, and no type parameter
     *        of this scope or an enclosing one may have one of them
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterFunction(@Nonnull final Collection<IGenericType> newTypeParameters) {
        Preconditions.checkArgument(
                newTypeParameters.stream().map(IGenericType::name).distinct().count() == newTypeParameters.size(),
                "duplicate type parameter");
        Preconditions.checkArgument(
                newTypeParameters.stream().noneMatch(typeParameter -> lookupTypeParameter(typeParameter.name()).isPresent()),
                "a type parameter must not have the name of a type parameter of an enclosing function");
        return new Scope(this, Maps.uniqueIndex(newTypeParameters, IGenericType::name), null, false, null, null, null);
    }

    /**
     * Returns the scope of the body of a function or a closure nested in this one, which a return in it leaves. It has
     * the inference and the element type of yields of this scope, the scope of the function or the closure.
     *
     * @param target the function or the closure that the body implements
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterBody(@Nonnull final ReturnTarget target) {
        return new Scope(this, ImmutableMap.of(), inference, false, yieldElementType, target, null);
    }

    /**
     * Returns the scope of a block nested in this one, which has the inference of this scope, its element type of
     * yields, and its target of returns: a block of a statement of control flow that joins the inference of this
     * scope, such as an if in a closure.
     *
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterBlock() {
        return new Scope(this, ImmutableMap.of(), inference, false, yieldElementType, returnTarget, null);
    }

    /**
     * Returns the scope of a block of an if or a for whose statement is typed with an inference of its own, as a
     * statement of a program or of a function body is. The scope has no inference, so that the statements of the block
     * are typed one by one, as the statements around the if or the for are. It has the element type of yields and the
     * target of returns of this scope, since the block runs as part of the block that the if or the for is in.
     *
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterBlockWithoutInference() {
        return new Scope(this, ImmutableMap.of(), null, false, yieldElementType, returnTarget, null);
    }

    /**
     * Returns the scope of a closure nested in this one, which has the inference of this scope. The scope has no
     * element type of yields: the closure can be called when no stream block is running, so it cannot yield, even
     * within a stream block. Its body gets the target of its returns, see {@link #enterBody}.
     *
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterClosure() {
        return new Scope(this, ImmutableMap.of(), inference, false, null, null, null);
    }

    /**
     * Returns the scope of the block of a stream block nested in this one, which has the inference of this scope, so
     * that the statements of the block join it, as those of a closure do. The scope has no target of returns: a yield
     * break ends a stream block.
     *
     * @param elementType the element type of the stream, which every value that a yield in the block adds must have
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterStream(@Nonnull final TypeInference.Term elementType) {
        return new Scope(this, ImmutableMap.of(), inference, false, elementType, null, null);
    }

    /**
     * Returns the scope of a statement outside closures and stream blocks, which types the statement with an inference
     * of its own. The scope declares what the statement declares in this scope.
     *
     * @param statementInference the inference of the statement
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterStatement(@Nonnull final TypeInference statementInference) {
        Preconditions.checkState(inference == null, "a statement of a closure joins the inference of its closure");
        return new Scope(this, ImmutableMap.of(), statementInference, true, yieldElementType, returnTarget, null);
    }

    /**
     * Returns the scope of an operator nested in this one: the scope of the block of the operator, or of a declaration
     * of a member by a qualified name. The scope declares into the tables of the operator, and a lookup searches them
     * first, so the members before a point are in scope there by their simple names. The scope has no inference, so
     * that each member is typed on its own, as a statement of a program is.
     *
     * @param binding the operator
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterOperator(@Nonnull final OperatorBinding binding) {
        return new Scope(this, ImmutableMap.of(), null, false, null, null, binding);
    }

    /**
     * Returns the scope that encloses this one, the scope in effect after the construct of this scope.
     *
     * @return the enclosing scope
     */
    @Nonnull
    Scope exit() {
        if (enclosing == null) {
            throw new IllegalStateException("the outermost scope has no enclosing scope");
        }
        return enclosing;
    }

    /**
     * Returns the inference that types the expressions in this scope.
     *
     * @return the inference, or {@code null} if no statement is being inferred here
     */
    @Nullable
    TypeInference inference() {
        return inference;
    }

    /**
     * Returns the element type of the stream that a yield in this scope adds to.
     *
     * @return the element type of the stream of the stream block that this scope is in, or {@code null} if this scope
     *         is in no stream block, or in a function or a closure within one
     */
    @Nullable
    TypeInference.Term yieldElementType() {
        return yieldElementType;
    }

    /**
     * Returns the function or the closure that a return in this scope leaves.
     *
     * @return the target of a return here, or {@code null} if no return can be here: at the top level of a program,
     *         and in a stream block
     */
    @Nullable
    ReturnTarget returnTarget() {
        return returnTarget;
    }

    /**
     * Returns whether a declaration in this scope is a statement of a program: whether this is the outermost scope, or
     * the scope of a statement in it.
     *
     * @return whether this scope declares into the outermost scope
     */
    boolean isTopLevel() {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            return Objects.requireNonNull(enclosing).isTopLevel();
        }
        return enclosing == null;
    }

    /**
     * Returns the operator whose members this scope declares, which a declaration in this scope records.
     *
     * @return the operator of the scope of an operator or of a statement in it, or {@code null} for every other scope;
     *         so a function that a member of an operator defines in its body is not a member
     */
    @Nullable
    IOperatorFragment declaringOperator() {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            return Objects.requireNonNull(enclosing).declaringOperator();
        }
        return operatorBinding == null ? null : operatorBinding.operator();
    }

    /**
     * Declares an operator of the program. The outermost scope holds the operators, since an operator is a statement
     * of a program.
     *
     * @param newOperator the operator, whose name the program must not declare yet as the name of an operator, or at
     *        the top level as the name of a type, a function, or a variable
     * @return the binding of the operator, which holds its members
     */
    @Nonnull
    OperatorBinding declareOperator(@Nonnull final IOperatorFragment newOperator) {
        if (enclosing != null) {
            return enclosing.declareOperator(newOperator);
        }
        Preconditions.checkArgument(!operatorAliases.containsKey(newOperator.name()),
                "a name can be declared only once in a scope");
        Preconditions.checkArgument(!namedTypes.containsKey(newOperator.name())
                && !values.containsKey(newOperator.name()), OPERATOR_NAME_CLASH);
        final OperatorBinding binding = new OperatorBinding(newOperator);
        Preconditions.checkArgument(operators.putIfAbsent(newOperator.name(), binding) == null,
                "an operator can be declared only once, and a declaration with a qualified name declares its operator "
                        + "if no statement before it does");
        return binding;
    }

    /**
     * Returns the operator that the given name names at the top level of the program: the operator of that name, or the
     * operator that an import gives that name.
     *
     * @param name the name of the operator
     * @return the operator, or empty if no operator has this name before this point
     */
    @Nonnull
    Optional<OperatorBinding> lookupOperator(@Nonnull final String name) {
        if (enclosing != null) {
            return enclosing.lookupOperator(name);
        }
        final OperatorBinding declared = operators.get(name);
        return Optional.ofNullable(declared == null ? operatorAliases.get(name) : declared);
    }

    /**
     * Returns the operator that the program declares by the given name, its own name, and not by a name that an import
     * gives it. Only the own name names an operator after the name of the package, {@code com.apple.scan}, and in a
     * declaration with a qualified name, {@code extern func scan.foo()}.
     *
     * @param name the name of the operator
     * @return the operator, or empty if the program declares no operator of this name before this point
     */
    @Nonnull
    Optional<OperatorBinding> lookupDeclaredOperator(@Nonnull final String name) {
        if (enclosing != null) {
            return enclosing.lookupDeclaredOperator(name);
        }
        return Optional.ofNullable(operators.get(name));
    }

    /**
     * Returns the operator that a name of one or more parts names: an operator of the program by its name,
     * {@code scan}, or with the name of the package before it, {@code com.apple.scan}.
     */
    @Nonnull
    private Optional<OperatorBinding> lookupOperator(@Nonnull final List<String> name) {
        final Optional<OperatorBinding> named = lookupOperator(name.get(0));
        if (name.size() == 1) {
            return named;
        }
        final IPackageStatementFragment program = packageStatement();
        // an operator hides a package of its name, and the members of an operator are no operators
        if (named.isPresent() || program == null || !name.subList(0, name.size() - 1).equals(program.name())) {
            return Optional.empty();
        }
        return lookupDeclaredOperator(Iterables.getLast(name));
    }

    /**
     * Imports the members of an operator that have the given name into the outermost scope, under the given name: the
     * type of the name, the function of the name, and the symbolic operators of that function, as
     * {@code import com.apple.scan.range} does. The outermost scope then holds the bindings of the operator, so a
     * reference through the import refers to the member itself, and a call of an imported overloaded function sees
     * the variants that the operator declares before the call. The names are names of the top level, so each must be
     * new there, and none can be the name of an operator.
     *
     * @param operator the operator
     * @param member the simple name of the members in the operator, which has a type or a function of this name
     * @param name the name of the members in the outermost scope: their own name, or the name that the import gives
     *        them
     */
    void importMember(@Nonnull final OperatorBinding operator, @Nonnull final String member,
                      @Nonnull final String name) {
        if (enclosing != null) {
            enclosing.importMember(operator, member, name);
            return;
        }
        final Optional<IType> type = operator.memberType(member);
        final Optional<CalleeBinding> function = operator.memberFunction(member);
        Preconditions.checkArgument(type.isPresent() || function.isPresent(), IMPORT_MEMBER);
        type.ifPresent(memberType -> declareNamedType(name, memberType));
        function.ifPresent(memberFunction -> {
            declare(name, memberFunction);
            // a symbolic operator keeps its symbol, which a renaming does not change
            operator.symbolicOperators.forEach((symbol, callee) -> {
                if (callee.equals(memberFunction)) {
                    declareSymbolicOperator(symbol, memberFunction);
                }
            });
        });
    }

    /**
     * Imports every member that an operator has at this point into the outermost scope, each under its own name, as
     * {@code import com.apple.scan.*} does. A member that the operator gets later is not imported.
     *
     * @param operator the operator
     */
    void importAllMembers(@Nonnull final OperatorBinding operator) {
        if (enclosing != null) {
            enclosing.importAllMembers(operator);
            return;
        }
        // a name of a type and a function is imported once, with both
        final ImmutableSet<String> members = ImmutableSet.<String>builder()
                .addAll(operator.namedTypes.keySet())
                .addAll(operator.values.keySet())
                .build();
        members.forEach(member -> importMember(operator, member, member));
    }

    /**
     * Gives an operator another name in the outermost scope, as {@code import com.apple.scan as s} does. The program
     * declares the operator, so its own name is in scope already, and an import of the operator under its own name
     * changes nothing.
     *
     * @param operator the operator
     * @param name the name of the operator in the outermost scope, which must be new there among the operators, and
     *        which no type, function, or variable of the top level can have
     */
    void importOperator(@Nonnull final OperatorBinding operator, @Nonnull final String name) {
        if (enclosing != null) {
            enclosing.importOperator(operator, name);
            return;
        }
        if (name.equals(operator.operator().name())) {
            return;
        }
        Preconditions.checkArgument(!namedTypes.containsKey(name) && !values.containsKey(name), OPERATOR_NAME_CLASH);
        Preconditions.checkArgument(!operators.containsKey(name) && operatorAliases.putIfAbsent(name, operator) == null,
                "a name can be declared only once in a scope");
    }

    /**
     * Declares the package that the program belongs to. The outermost scope holds it, so that every declaration of the
     * program finds it.
     *
     * @param newPackageStatement the package statement of the program
     */
    void declarePackage(@Nonnull final IPackageStatementFragment newPackageStatement) {
        if (enclosing != null) {
            enclosing.declarePackage(newPackageStatement);
            return;
        }
        Preconditions.checkState(packageStatement == null, "a program belongs to one package at most");
        packageStatement = newPackageStatement;
    }

    /**
     * Returns the package that the program belongs to.
     *
     * @return the package statement of the program, or {@code null} if the program has not named a package
     */
    @Nullable
    IPackageStatementFragment packageStatement() {
        return enclosing == null ? packageStatement : enclosing.packageStatement();
    }

    /**
     * Declares a variable in this scope. The variable belongs to the inference of this scope.
     *
     * @param name the name of the variable, which this scope must not declare yet, and the outermost scope not as an
     *        operator
     * @param type the type of the variable, which can contain variables of the inference of this scope
     */
    void declareVariable(@Nonnull final String name, @Nonnull final TypeInference.Term type) {
        declare(name, new VariableBinding(type, inference));
    }

    /**
     * Declares a function in this scope. A function is declared once its definition is built, so that a reference to it
     * can refer to the definition; its body therefore cannot call it.
     *
     * @param function the definition or declaration of the function, whose name this scope must not declare yet, and
     *        the outermost scope not as an operator
     * @return the binding of the function
     */
    @Nonnull
    FunctionBinding declareFunction(@Nonnull final IFunctionFragment function) {
        final FunctionBinding binding = new FunctionBinding(function);
        declare(function.name(), binding);
        return binding;
    }

    /**
     * Declares an overloaded function in this scope. Its variants are declared after it, in this scope, see
     * {@link #declareVariant}.
     *
     * @param function the overloaded function, whose name this scope must not declare yet, and the outermost scope not
     *        as an operator
     * @return the binding of the function, which collects its variants
     */
    @Nonnull
    OverloadedFunctionBinding declareOverloadedFunction(@Nonnull final IOverloadedFunctionFragment function) {
        final OverloadedFunctionBinding binding = new OverloadedFunctionBinding(function);
        declare(function.name(), binding);
        return binding;
    }

    /**
     * Returns the overloaded function of the given name that this scope declares. Only in that scope can a variant of
     * the function be declared. The scope of a statement looks in the scope that encloses it, which its declarations
     * go to.
     *
     * @param name the name of the overloaded function
     * @return the overloaded function, or empty if this scope declares no overloaded function of this name
     */
    @Nonnull
    Optional<OverloadedFunctionBinding> overloadedFunction(@Nonnull final String name) {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            return Objects.requireNonNull(enclosing).overloadedFunction(name);
        }
        return values.get(name) instanceof OverloadedFunctionBinding function
                ? Optional.of(function)
                : Optional.empty();
    }

    /**
     * Declares a variant of an overloaded function that this scope declares. A call that follows the variant can then
     * select it.
     *
     * @param variant the variant, which must be a variant of an overloaded function of this scope, with a key that no
     *        other variant of that function has
     */
    void declareVariant(@Nonnull final IFunctionFragment variant) {
        final IOverloadedFunctionFragment overloadedFunction = variant.variant()
                .orElseThrow(() -> new IllegalArgumentException("only a variant can be declared as a variant"))
                .overloadedFunction();
        overloadedFunction(variant.name())
                .filter(function -> function.function().equals(overloadedFunction))
                .orElseThrow(() -> new IllegalArgumentException(VARIANT_PLACE))
                .addVariant(variant);
    }

    /**
     * Declares a symbolic operator in this scope, the operator of an {@code @infix} or a {@code @prefix} annotation of
     * a function.
     *
     * @param operator the symbolic operator, which this scope must not declare yet
     * @param function the function that the operator calls
     */
    void declareSymbolicOperator(@Nonnull final SymbolicOperator operator, @Nonnull final CalleeBinding function) {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            Objects.requireNonNull(enclosing).declareSymbolicOperator(operator, function);
            return;
        }
        Preconditions.checkArgument(symbolicOperators.putIfAbsent(operator, function) == null,
                "a symbolic operator can be declared only once in a scope");
    }

    /**
     * Returns the function that a symbolic operator calls: the function of the operator that this scope declares or,
     * if there is none, the nearest enclosing scope that declares one.
     *
     * @param operator the symbolic operator
     * @return the function that the operator calls, or empty if no function of this operator is in scope
     */
    @Nonnull
    Optional<CalleeBinding> lookupSymbolicOperator(@Nonnull final SymbolicOperator operator) {
        final CalleeBinding function = symbolicOperators.get(operator);
        if (function != null) {
            return Optional.of(function);
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupSymbolicOperator(operator);
    }

    private void declare(@Nonnull final String name, @Nonnull final Binding binding) {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            Objects.requireNonNull(enclosing).declare(name, binding);
            return;
        }
        checkNoOperatorNamed(name);
        Preconditions.checkArgument(values.putIfAbsent(name, binding) == null,
                "a name can be declared only once in a scope");
    }

    /**
     * Checks that this scope declares no operator of the given name. Only the outermost scope declares operators, so
     * the check rejects a type, a function, or a variable with the name of an operator only at the top level.
     */
    private void checkNoOperatorNamed(@Nonnull final String name) {
        Preconditions.checkArgument(!operators.containsKey(name) && !operatorAliases.containsKey(name),
                OPERATOR_NAME_CLASH);
    }

    /**
     * Declares an extern type in this scope.
     *
     * @param declaration the declaration of the type, whose name this scope must not declare yet as a type, and the
     *        outermost scope not as an operator
     */
    void declareExternType(@Nonnull final ITypeDeclarationFragment declaration) {
        declareNamedType(declaration.name(), new IExternType(declaration, false));
    }

    /**
     * Declares a type alias in this scope, so that a type that names the alias is the type that the alias stands for.
     *
     * @param alias the type alias, whose name this scope must not declare yet as a type, and the outermost scope not as
     *        an operator
     */
    void declareTypeAlias(@Nonnull final ITypeAliasFragment alias) {
        declareNamedType(alias.name(), alias.type());
    }

    private void declareNamedType(@Nonnull final String name, @Nonnull final IType type) {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            Objects.requireNonNull(enclosing).declareNamedType(name, type);
            return;
        }
        checkNoOperatorNamed(name);
        Preconditions.checkArgument(!typeParameters.containsKey(name) && namedTypes.putIfAbsent(name, type) == null,
                "a name can be declared only once in a scope");
    }

    /**
     * Returns the type of the given name: a type parameter, an extern type, or the type that a type alias stands for,
     * that is declared in this scope or, if there is none, in the nearest enclosing scope that declares one.
     *
     * @param name the name of the type
     * @return the type, or empty if no type of this name is in scope; a type parameter and an extern type are not
     *         nullable, while the type of an alias can be
     */
    @Nonnull
    Optional<IType> lookupType(@Nonnull final String name) {
        final IGenericType typeParameter = typeParameters.get(name);
        if (typeParameter != null) {
            return Optional.of(typeParameter);
        }
        final IType namedType = namedTypes.get(name);
        if (namedType != null) {
            return Optional.of(namedType);
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupType(name);
    }

    /**
     * Returns the type of the given name of one or more parts. A name of one part is a type in scope, see
     * {@link #lookupType(String)}. A name of more parts is a type that is a member of an operator: {@code scan.range}
     * is the member {@code range} of the operator {@code scan}, and {@code com.apple.scan.range} is the same member,
     * named with the name of the package, {@code com.apple}. As in Java, the name of an operator hides the name of a
     * package: if an operator has the name of the first part, the second part is a member of that operator. Other types
     * do not hide an operator, since they have no members.
     *
     * @param name the parts of the name, in order
     * @return the type, or empty if the name names no type
     */
    @Nonnull
    Optional<IType> lookupType(@Nonnull final List<String> name) {
        final String member = Iterables.getLast(name);
        if (name.size() == 1) {
            return lookupType(member);
        }
        return lookupOperator(name.subList(0, name.size() - 1)).flatMap(binding -> binding.memberType(member));
    }

    /**
     * Returns the type parameter of the given name that is declared in this scope or, if there is none, in the nearest
     * enclosing scope that declares one.
     *
     * @param name the name of the type parameter
     * @return the type parameter, or empty if no type parameter of this name is in scope
     */
    @Nonnull
    Optional<IGenericType> lookupTypeParameter(@Nonnull final String name) {
        final IGenericType typeParameter = typeParameters.get(name);
        if (typeParameter != null) {
            return Optional.of(typeParameter);
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupTypeParameter(name);
    }

    /**
     * Returns the variable or function of the given name that is declared in this scope or, if there is none, in the
     * nearest enclosing scope that declares one.
     *
     * @param name the name of the variable or function
     * @return what the name stands for, or empty if no variable or function of this name is in scope
     */
    @Nonnull
    Optional<Binding> lookupValue(@Nonnull final String name) {
        final Binding binding = values.get(name);
        if (binding != null) {
            return Optional.of(binding);
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupValue(name);
    }

    /**
     * Returns the function of the given name that is declared in this scope or, if there is none, in the nearest
     * enclosing scope that declares one. Unlike {@link #lookupValue}, the lookup skips variables of the name: a dot call,
     * {@code x.f(1)}, calls a function, so a variable {@code f} must not hide the function there.
     *
     * @param name the name of the function
     * @return the function, which can be overloaded, or empty if no function of this name is in scope
     */
    @Nonnull
    Optional<CalleeBinding> lookupFunction(@Nonnull final String name) {
        if (values.get(name) instanceof CalleeBinding function) {
            return Optional.of(function);
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupFunction(name);
    }

    /**
     * What the name of a value stands for: a variable or a function, which can be overloaded.
     */
    sealed interface Binding permits VariableBinding, CalleeBinding {
    }

    /**
     * What a call can name: a function, or an overloaded function, whose call calls one of its variants.
     */
    sealed interface CalleeBinding extends Binding permits FunctionBinding, OverloadedFunctionBinding {
    }

    /**
     * A variable, the variable of an assignment or a parameter, with its type.
     *
     * @param type the type of the variable
     * @param owner the inference of the scope that declares the variable, which the type is a term of, or {@code null}
     *        if the type is known
     */
    record VariableBinding(@Nonnull TypeInference.Term type, @Nullable TypeInference owner) implements Binding {
    }

    /**
     * A function, held by its definition or its declaration, which a reference to the function refers to.
     *
     * @param function the definition or declaration of the function
     */
    record FunctionBinding(@Nonnull IFunctionFragment function) implements CalleeBinding {
        /**
         * Returns the type parameters of the function, which a reference to it instantiates.
         *
         * @return the type parameters in order
         */
        @Nonnull
        List<IGenericType> typeParameters() {
            return function.typeParameters();
        }

        /**
         * Returns the type of the function, in terms of its type parameters.
         *
         * @return the function type
         */
        @Nonnull
        IFunctionType type() {
            return function.type();
        }
    }

    /**
     * An overloaded function, with the variants that its scope declares after it. The variants are added as the
     * statements of the scope are inferred, so a binding is a mutable part of a scope, as the names are. A call sees
     * only the variants declared before it, so it takes a copy of them, see {@link #variants()}.
     */
    static final class OverloadedFunctionBinding implements CalleeBinding {
        @Nonnull
        private final IOverloadedFunctionFragment function;
        @Nonnull
        private final List<IFunctionFragment> variants = new ArrayList<>();

        OverloadedFunctionBinding(@Nonnull final IOverloadedFunctionFragment function) {
            this.function = function;
        }

        /**
         * Returns the overloaded function.
         *
         * @return the declaration of the overloaded function
         */
        @Nonnull
        IOverloadedFunctionFragment function() {
            return function;
        }

        /**
         * Returns the variants declared so far.
         *
         * @return the variants in the order of their declaration
         */
        @Nonnull
        ImmutableList<IFunctionFragment> variants() {
            return ImmutableList.copyOf(variants);
        }

        /**
         * Adds a variant. No two variants of a function have the same key, so a call with type arguments selects one
         * variant at most.
         */
        private void addVariant(@Nonnull final IFunctionFragment variant) {
            final List<IType> key = typeArguments(variant);
            Preconditions.checkArgument(variants.stream().noneMatch(other -> typeArguments(other).equals(key)),
                    "two variants of an overloaded function cannot have the same type arguments");
            variants.add(variant);
        }

        @Nonnull
        private static List<IType> typeArguments(@Nonnull final IFunctionFragment variant) {
            // only variants are added
            return variant.variant().orElseThrow().typeArguments();
        }
    }

    /**
     * An operator of the program, with the tables of its members: the types, the values, and the symbolic operators of
     * its functions. Like the tables of a scope, they are filled as the statements of the program are inferred, so a
     * binding is a mutable part of the outermost scope. Every scope of the operator, see {@link #enterOperator},
     * declares into the same tables.
     */
    static final class OperatorBinding {
        @Nonnull
        private final IOperatorFragment operator;
        @Nonnull
        private final Map<String, IType> namedTypes = new LinkedHashMap<>();
        @Nonnull
        private final Map<String, Binding> values = new LinkedHashMap<>();
        @Nonnull
        private final Map<SymbolicOperator, CalleeBinding> symbolicOperators = new EnumMap<>(SymbolicOperator.class);

        OperatorBinding(@Nonnull final IOperatorFragment operator) {
            this.operator = operator;
        }

        /**
         * Returns the operator.
         *
         * @return the operator, which every member records
         */
        @Nonnull
        IOperatorFragment operator() {
            return operator;
        }

        /**
         * Returns the type of the given name that is a member of the operator: an extern type, or the type that a type
         * alias stands for.
         *
         * @param name the simple name of the member
         * @return the type, or empty if the operator has no type of this name
         */
        @Nonnull
        Optional<IType> memberType(@Nonnull final String name) {
            return Optional.ofNullable(namedTypes.get(name));
        }

        /**
         * Returns the function of the given name that is a member of the operator, also an overloaded one.
         *
         * @param name the simple name of the member
         * @return the function, or empty if the operator has no function of this name
         */
        @Nonnull
        Optional<CalleeBinding> memberFunction(@Nonnull final String name) {
            // the members of an operator are types and functions, so its values are functions
            return values.get(name) instanceof CalleeBinding function ? Optional.of(function) : Optional.empty();
        }
    }

    /**
     * The function or the closure that a return leaves: the term of its result type, which is the context of the value
     * of a return, and whether a return with a value was inferred. The latter decides the result type of a closure
     * that does not state it: a body that is not a single expression returns {@code void} unless a return has a value.
     */
    static final class ReturnTarget {
        @Nonnull
        private final TypeInference.Term resultType;
        private boolean returnsValue;

        /**
         * Creates the target of the returns of a body.
         *
         * @param resultType the term of the result type of the function or the closure
         */
        ReturnTarget(@Nonnull final TypeInference.Term resultType) {
            this.resultType = resultType;
        }

        /**
         * {@return the term of the result type of the function or the closure}
         */
        @Nonnull
        TypeInference.Term resultType() {
            return resultType;
        }

        /**
         * {@return whether a return with a value was inferred}
         */
        boolean returnsValue() {
            return returnsValue;
        }

        /**
         * Records that a return with a value was inferred.
         */
        void addValueReturn() {
            returnsValue = true;
        }
    }
}
