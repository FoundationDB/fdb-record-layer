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
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IModuleFragment;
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
import java.util.function.Supplier;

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
 * <p>The outermost scope holds the modules of the program, see {@link ModuleBinding}. Each module has tables of
 * its members: types, values, and symbolic operators. The scope of a module, see {@link #enterModule}, declares
 * into these tables, and a lookup in it searches them first, so a member is in scope there by its simple name. The
 * tables outlive the scope: a qualified name after the block of the module, and a template instance that the checker
 * checks after the block, find the members there. Outside the module, a qualified name names a member: a type, see
 * {@link #lookupType(List)}, and in an expression the functions of a name, see
 * {@link ModuleBinding#memberFunctions}.</p>
 *
 * <p>Modules have a namespace of their own, but at the top level of a program, a module and a type, a function,
 * or a variable cannot have the same name, so that a name there has one meaning. The outermost scope checks this in
 * both orders of declaration. In the other scopes, a type, a function, or a variable can have the name of a module,
 * and so can a member of a module. A type does not hide a module: the first part of a qualified type name is
 * never a type, because a type has no members.</p>
 *
 * <p>An import adds names to the outermost scope, as a declaration of the top level does, see {@link #importMember},
 * {@link #importAllMembers}, and {@link #importModule}. It adds the bindings that the module holds, so a reference
 * through an import refers to the member itself. The imported names follow the rules for the names of the top level:
 * each is new in its namespace, and none is the name of a module. An import can give a module another name,
 * which names the module in a qualified name, but only the own name of the module names it after the name of the
 * package, see {@link #lookupQualifiedModule}.</p>
 *
 * <p>An import can also name a module of another file of a library, see {@code FrlIrLibrary}. The outermost scope
 * holds these modules, see {@link #root(Map)}, but only an import makes one of them available. A program cannot add a
 * member to such a module, since a declaration has a simple name and a member is declared in the block of its
 * module. A fully qualified name, such as {@code com.apple.scan.range}, names a module only if the program declares
 * or imports it, see {@link #lookupQualifiedModule}.</p>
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
 * <p>Likewise, the scope of the value case of a consume with a state holds the type of the state, which a continue in
 * the case gives for the next element, see {@link #enterConsumeCase}. The blocks of its ifs and switches inherit it.
 * The other cases, for loops, functions, closures, and stream blocks have none, so a continue belongs to the innermost
 * consume around it.</p>
 *
 * <p>A scope holds the type parameters themselves rather than their names, so that a reference to a type parameter
 * resolves to the type that the enclosing function declares. Likewise, a function and an extern type are held by the
 * fragment that defines or declares them, so that a reference resolves to that fragment once, where it is parsed.</p>
 */
final class Scope {

    /**
     * The message of the exception if a block declares an overloaded function. Only the top level of a program and a
     * module can declare one, see {@link #isTopLevelOrModule}. The variants are in the block of the overloaded
     * function, so the rule applies to the variants too.
     */
    @Nonnull
    static final String OVERLOADED_FUNCTION_PLACE = "only the top level of a program and a module can declare an "
            + "overloaded function and its variants";

    /**
     * The message of the exception if the type of a type alias of a module needs the alias itself, directly or
     * through other type aliases, see {@link LazyTypeAlias}.
     */
    @Nonnull
    static final String TYPE_ALIAS_CYCLE = "a type alias cannot contain itself, also not through other aliases";

    /**
     * The message of the exception if a scope declares a name twice: two variables, a variable and a function, or two
     * types of the name. Functions of a name can differ in their labels, see {@link FunctionsBinding}.
     */
    @Nonnull
    private static final String NAME_DECLARED_TWICE = "a name can be declared only once in a scope";

    /**
     * The message of the exception if a module and a type, a function, or a variable at the top level of a program
     * have the same name.
     */
    @Nonnull
    private static final String MODULE_NAME_CLASH = "at the top level of a program, a module and a type, a "
            + "function, or a variable cannot have the same name";

    /**
     * The message of the exception if a type that is not a generic type alias has type arguments.
     */
    @Nonnull
    private static final String TYPE_ARGUMENTS_OF_ALIAS_ONLY = "only a generic type alias takes type arguments";

    /**
     * The message of the exception if an import names a member that its module does not have.
     */
    @Nonnull
    private static final String IMPORT_MEMBER = "an import names a type or a function of its module";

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
     * The type of the state of the consume whose value case this scope is in, which a continue here gives for the next
     * element, or {@code null} if no continue can be here: outside of the value case of a consume with a state, in its
     * end case and its stopped case, in a for loop, which a continue would leave too, and in a function, a closure, or
     * a stream block, which can run when the loop is not running.
     */
    @Nullable
    private final TypeInference.Term continueState;

    /**
     * The kind of the innermost loop around this scope, which a break or a continue without a value here belongs to,
     * or {@link LoopKind#NONE} if neither can be here: outside of loops, in the end case and the stopped case of a
     * consume, and in a function, a closure, or a stream block, which can run when the loop is not running.
     */
    @Nonnull
    private final LoopKind loopKind;

    /**
     * Whether this is the scope of a function, a closure, or a stream block: a body that can run when the body around
     * it does not run. A lookup that leaves such a scope cannot find a var, see {@link #isVarOfEnclosingBody}.
     */
    private final boolean isBody;

    /**
     * The type arguments of the template instance whose scope this is, by the names of the type parameters of the
     * template, see {@link #enterInstance}; empty for every other scope. In the scope of a template instance, the name
     * of a type parameter stands for its concrete type, so that the checker checks the body of the template for these
     * types.
     */
    @Nonnull
    private ImmutableMap<String, IType> instanceTypes = ImmutableMap.of();
    /**
     * The names of the packs among the type parameters of a template instance, whose types in {@link #instanceTypes}
     * are the records of their fields.
     */
    @Nonnull
    private ImmutableSet<String> instancePacks = ImmutableSet.of();

    /**
     * The extern types and the type aliases declared in this scope, by name, see {@link NamedType}. Like
     * {@link #values}, they are declared while the statements of the scope are inferred. In the scope of a module,
     * they are the types of the module.
     */
    @Nonnull
    private final Map<String, NamedType> namedTypes;

    /**
     * The variables and functions declared in this scope, by name. They are declared while the statements of the scope
     * are inferred, so, like the named types and the package, they are mutable parts of a scope. In the scope of a
     * module, they are the functions of the module.
     */
    @Nonnull
    private final Map<String, Binding> values;

    /**
     * The symbolic operators declared in this scope, each with the function that it calls. Like {@link #values}, they
     * are declared while the statements of the scope are inferred. In the scope of a module, they are the symbolic
     * operators of the functions of the module.
     */
    @Nonnull
    private final Map<SymbolicOperator, CalleeBinding> symbolicOperators;

    /**
     * The module whose members this scope declares, or {@code null} if this is not the scope of a module.
     */
    @Nullable
    private final ModuleBinding moduleBinding;

    /**
     * The modules of the program, by name, held by the outermost scope.
     */
    @Nonnull
    private final Map<String, ModuleBinding> modules = new LinkedHashMap<>();

    /**
     * The names that imports give modules, held by the outermost scope: another name, as
     * {@code import com.apple.scan as s} gives the module {@code scan} the name {@code s}, and the own name of a
     * module of another file, as {@code import com.apple.Logic} gives it.
     */
    @Nonnull
    private final Map<String, ModuleBinding> importedModules = new LinkedHashMap<>();

    /**
     * The modules that the program declares or imports, by their fully qualified names, held by the outermost scope.
     * A fully qualified name in a type or an expression names one of them.
     */
    @Nonnull
    private final Map<List<String>, ModuleBinding> qualifiedModules = new LinkedHashMap<>();

    /**
     * The modules of other files that an import can name, by their fully qualified names, held by the outermost
     * scope: the modules of the files of a library that the library checks before this program.
     */
    @Nonnull
    private ImmutableMap<List<String>, ModuleBinding> libraryModules = ImmutableMap.of();

    /**
     * The package that the program belongs to, held by the outermost scope, or {@code null} if the program has not
     * named one. Its first statement does that, so the package is known before anything is declared in it.
     */
    @Nullable
    private IPackageStatementFragment packageStatement;

    private Scope(@Nullable final Scope enclosing, @Nonnull final ImmutableMap<String, IGenericType> typeParameters,
                  @Nullable final TypeInference inference, final boolean isStatement,
                  @Nullable final TypeInference.Term yieldElementType, @Nullable final ReturnTarget returnTarget,
                  @Nullable final TypeInference.Term continueState, @Nonnull final LoopKind loopKind,
                  final boolean isBody, @Nullable final ModuleBinding moduleBinding) {
        this.enclosing = enclosing;
        this.loopKind = loopKind;
        this.isBody = isBody;
        this.typeParameters = typeParameters;
        this.inference = inference;
        this.isStatement = isStatement;
        this.yieldElementType = yieldElementType;
        this.returnTarget = returnTarget;
        this.continueState = continueState;
        this.moduleBinding = moduleBinding;
        if (moduleBinding == null) {
            this.namedTypes = new LinkedHashMap<>();
            this.values = new LinkedHashMap<>();
            this.symbolicOperators = new EnumMap<>(SymbolicOperator.class);
        } else {
            this.namedTypes = moduleBinding.namedTypes;
            this.values = moduleBinding.values;
            this.symbolicOperators = moduleBinding.symbolicOperators;
        }
    }

    /**
     * Returns the outermost scope, the scope of the statements of a program.
     *
     * @return a new scope that is enclosed by no other scope
     */
    @Nonnull
    static Scope root() {
        return root(ImmutableMap.of());
    }

    /**
     * Returns the outermost scope of a program in a library, whose imports can name the modules of other files of
     * the library.
     *
     * @param libraryModules the modules of the files that the library checks before the program, by their fully
     *        qualified names, see {@link IModuleFragment#fullyQualifiedName()}
     * @return a new scope that is enclosed by no other scope
     */
    @Nonnull
    static Scope root(@Nonnull final Map<List<String>, ModuleBinding> libraryModules) {
        final Scope root = new Scope(null, ImmutableMap.of(), null, false, null, null, null, LoopKind.NONE, false, null);
        root.libraryModules = ImmutableMap.copyOf(libraryModules);
        return root;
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
        return new Scope(this, Maps.uniqueIndex(newTypeParameters, IGenericType::name), null, false, null, null, null,
                LoopKind.NONE, true, null);
    }

    /**
     * Returns the scope of a template instance nested in this one, the scope in which the template was declared,
     * see {@link com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment}. It is the scope of a function
     * without type parameters: the name of each type parameter of the template stands for its type argument instead, so
     * the checker checks the body of the template for these concrete types.
     *
     * @param typeParameters the type parameters of the template, in order
     * @param typeArguments one concrete type for each type parameter, in the same order
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterInstance(@Nonnull final List<IGenericType> typeParameters, @Nonnull final List<IType> typeArguments) {
        Preconditions.checkArgument(typeParameters.size() == typeArguments.size(),
                "a template instance needs one type argument for each type parameter");
        final Scope instance = new Scope(this, ImmutableMap.of(), null, false, null, null, null, LoopKind.NONE, true,
                null);
        final ImmutableMap.Builder<String, IType> types = ImmutableMap.builder();
        for (int i = 0; i < typeParameters.size(); i++) {
            types.put(typeParameters.get(i).name(), typeArguments.get(i));
        }
        instance.instanceTypes = types.build();
        instance.instancePacks = typeParameters.stream()
                .filter(IGenericType::isPack)
                .map(IGenericType::name)
                .collect(ImmutableSet.toImmutableSet());
        return instance;
    }

    /**
     * Returns what the name of a parameter pack stands for, where it is expanded, as in {@code record<repeat each F>}:
     * in a template instance, the record of the fields of the pack, and elsewhere the pack itself.
     *
     * @param name the name of the pack
     * @return the record of the fields or the pack, or empty if the name is not a pack in this scope
     */
    @Nonnull
    Optional<IType> lookupPack(@Nonnull final String name) {
        if (instanceTypes.containsKey(name)) {
            return instancePacks.contains(name) ? Optional.of(instanceTypes.get(name)) : Optional.empty();
        }
        final IGenericType typeParameter = typeParameters.get(name);
        if (typeParameter != null) {
            return typeParameter.isPack() ? Optional.of(typeParameter) : Optional.empty();
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupPack(name);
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
        return new Scope(this, ImmutableMap.of(), inference, false, yieldElementType, target, null, LoopKind.NONE,
                false, null);
    }

    /**
     * Returns the scope of a block nested in this one, which has the inference of this scope, its element type of
     * yields, its target of returns, and its state of continues: a block of a statement of control flow that joins the
     * inference of this scope, such as an if in a closure.
     *
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterBlock() {
        return new Scope(this, ImmutableMap.of(), inference, false, yieldElementType, returnTarget, continueState,
                loopKind, false, null);
    }

    /**
     * Returns the scope of a case of a consume nested in this one, which joins the inference of this scope, as a block
     * of a statement of control flow does. A continue in the case gives the state of the consume for the next element,
     * so the value case of a consume with a state has the type of that state, and the other cases have none: the end
     * case and the stopped case end the loop, and a value case of a consume without a state cannot continue it. A
     * continue therefore belongs to the innermost consume around it.
     *
     * @param newContinueState the type of the state of the consume for the value case of a consume with a state, or
     *        {@code null}
     * @param newLoopKind the kind of loop that a break or a continue without a value in the case belongs to: the
     *        consume for its value case, and {@link LoopKind#NONE} for its end case and its stopped case
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterConsumeCase(@Nullable final TypeInference.Term newContinueState, @Nonnull final LoopKind newLoopKind) {
        return new Scope(this, ImmutableMap.of(), inference, false, yieldElementType, returnTarget, newContinueState,
                newLoopKind, false, null);
    }

    /**
     * Returns the scope of the variable of a for loop nested in this one, which the body of the loop is nested in. It
     * has the element type of yields and the target of returns of this scope, but no state of continues: a continue
     * would leave the for loop, and then end the case of the consume around it, which a reader of the loop would not
     * expect.
     *
     * @param withInference whether the scope has the inference of this scope, or none, as a block of an if or a for
     *        whose statement has an inference of its own, see {@link #enterBlockWithoutInference}
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterForLoop(final boolean withInference) {
        return new Scope(this, ImmutableMap.of(), withInference ? inference : null, false, yieldElementType,
                returnTarget, null, LoopKind.FOR, false, null);
    }

    /**
     * Returns the scope of a while loop nested in this one, which the body of the loop is nested in. As the scope of a
     * for loop, it has the element type of yields and the target of returns of this scope, but no state of continues:
     * a continue with a value gives the next state of a consume, and a while loop has no state.
     *
     * @param withInference whether the scope has the inference of this scope, or none, see {@link #enterForLoop}
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterWhileLoop(final boolean withInference) {
        return new Scope(this, ImmutableMap.of(), withInference ? inference : null, false, yieldElementType,
                returnTarget, null, LoopKind.WHILE, false, null);
    }

    /**
     * Returns the scope of one copy of the block of a pack loop nested in this one, see {@code packLoop} in the grammar.
     * It has the element type of yields and the target of returns of this scope, but no kind of loop and no state of
     * continues: the checker unrolls the loop, so no break or continue can belong to it, and one that would leave a
     * loop around it would skip the remaining copies, which a reader of the loop would not expect.
     *
     * @param withInference whether the scope has the inference of this scope, or none, see {@link #enterForLoop}
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterPackLoop(final boolean withInference) {
        return new Scope(this, ImmutableMap.of(), withInference ? inference : null, false, yieldElementType,
                returnTarget, null, LoopKind.NONE, false, null);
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
        return new Scope(this, ImmutableMap.of(), null, false, yieldElementType, returnTarget, continueState, loopKind,
                false, null);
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
        return new Scope(this, ImmutableMap.of(), inference, false, null, null, null, LoopKind.NONE, true, null);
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
        return new Scope(this, ImmutableMap.of(), inference, false, elementType, null, null, LoopKind.NONE, true,
                null);
    }

    /**
     * Returns the scope of a call that has an inference of its own, as a call of a template that does not state its
     * result type: the callee and the arguments are inferred and solved before the statement around the call goes on.
     * A variable of the statement around the call has another inference, so the call can use it only once its type is
     * known. The scope declares nothing, and a return, a yield, a continue, and a break in the call belong to a closure
     * or a stream block in it.
     *
     * @param callInference the inference of the call
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterCall(@Nonnull final TypeInference callInference) {
        return new Scope(this, ImmutableMap.of(), callInference, false, null, null, null, LoopKind.NONE, false, null);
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
        return new Scope(this, ImmutableMap.of(), statementInference, true, yieldElementType, returnTarget,
                continueState, loopKind, false, null);
    }

    /**
     * Returns the scope of a module nested in this one, the scope of the block of the module. The scope declares into
     * the tables of the module, and a lookup searches them first, so the members are in scope there by their simple
     * names. The scope has no inference, so that each member is typed on its own, as a statement of a program is.
     *
     * @param binding the module
     * @return a new scope enclosed by this one
     */
    @Nonnull
    Scope enterModule(@Nonnull final ModuleBinding binding) {
        return new Scope(this, ImmutableMap.of(), null, false, null, null, null, LoopKind.NONE, false, binding);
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
     * Returns the type of the state that a continue in this scope gives for the next element of its consume.
     *
     * @return the type of the state of the consume whose value case this scope is in, or {@code null} if no continue
     *         can be here, see {@link #enterConsumeCase}
     */
    @Nullable
    TypeInference.Term continueState() {
        return continueState;
    }

    /**
     * Returns the kind of the innermost loop around this scope, which a break or a continue without a value here
     * belongs to.
     *
     * @return the kind of the loop, or {@link LoopKind#NONE} if no break and no continue without a value can be here
     */
    @Nonnull
    LoopKind loopKind() {
        return loopKind;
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
     * Returns the module whose members this scope declares, which a declaration in this scope records.
     *
     * @return the module of the scope of a module or of a statement in it, or {@code null} for every other scope;
     *         so a function that a member of a module defines in its body is not a member
     */
    @Nullable
    IModuleFragment declaringModule() {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            return Objects.requireNonNull(enclosing).declaringModule();
        }
        return moduleBinding == null ? null : moduleBinding.module();
    }

    /**
     * Returns whether a declaration in this scope is at the top level of a program or in a module. Only there can an
     * overloaded function, a variant, or a template be declared. A reference names these functions by an identity of
     * the module, the name, the key, and the type arguments, see
     * {@link com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment}. These parts identify a function
     * only where a name is declared once: a module and the top level of a program each declare a name only once. A
     * block can declare a name again that another block declares, so these parts would not identify a function there.
     *
     * @return whether this is the outermost scope or the scope of a module, or the scope of a statement in one of them
     */
    boolean isTopLevelOrModule() {
        return isTopLevel() || declaringModule() != null;
    }

    /**
     * Returns whether a function has the signature of the declaration of its signature, see {@link FunctionBinding}:
     * the same type. A declaration of a function that does not state its result type has a marker for it, see
     * {@link IFunctionTemplateFragment#INFERRED_RESULT_TYPE}, so the function needs only the same parameter types.
     *
     * @param defined the function: its definition, or the template that it is
     * @param declared the declaration of its signature
     * @return whether the function has the signature of the declaration
     */
    private static boolean hasSignatureOf(@Nonnull final IFunctionFragment defined,
                                          @Nonnull final IFunctionFragment declared) {
        if (IFunctionTemplateFragment.isInferredResultType(declared.resultType())) {
            return defined.type().parameterTypes().equals(declared.type().parameterTypes());
        }
        return defined.type().equals(declared.type());
    }

    /**
     * Declares a module of the program. The outermost scope holds the modules, since a module is a statement
     * of a program.
     *
     * @param newModule the module, whose name the program must not declare yet as the name of a module, or at
     *        the top level as the name of a type, a function, or a variable
     * @return the binding of the module, which holds its members
     */
    @Nonnull
    ModuleBinding declareModule(@Nonnull final IModuleFragment newModule) {
        if (enclosing != null) {
            return enclosing.declareModule(newModule);
        }
        Preconditions.checkArgument(!importedModules.containsKey(newModule.name()),
                "a name can be declared only once in a scope");
        Preconditions.checkArgument(!namedTypes.containsKey(newModule.name())
                && !values.containsKey(newModule.name()), MODULE_NAME_CLASH);
        final ModuleBinding binding = new ModuleBinding(newModule);
        Preconditions.checkArgument(modules.putIfAbsent(newModule.name(), binding) == null,
                "a module can be declared only once");
        qualifiedModules.put(newModule.fullyQualifiedName(), binding);
        return binding;
    }

    /**
     * Returns the modules that the program declares, which other files of a library can import.
     *
     * @return the modules, by their fully qualified names, in the order of their declaration
     */
    @Nonnull
    ImmutableMap<List<String>, ModuleBinding> declaredModules() {
        if (enclosing != null) {
            return enclosing.declaredModules();
        }
        return modules.values()
                .stream()
                .collect(ImmutableMap.toImmutableMap(binding -> binding.module().fullyQualifiedName(),
                        binding -> binding));
    }

    /**
     * Returns the module that the given name names at the top level of the program: the module of that name, or the
     * module that an import gives that name.
     *
     * @param name the name of the module
     * @return the module, or empty if no module has this name before this point
     */
    @Nonnull
    Optional<ModuleBinding> lookupModule(@Nonnull final String name) {
        if (enclosing != null) {
            return enclosing.lookupModule(name);
        }
        final ModuleBinding declared = modules.get(name);
        return Optional.ofNullable(declared == null ? importedModules.get(name) : declared);
    }

    /**
     * Returns the module that a fully qualified name names, {@code com.apple.scan}: a module that the program
     * declares or imports before this point. The name of the package comes first, so the module of a name of one
     * part is a module of a program without a package.
     *
     * @param name the parts of the name, in order
     * @return the module, or empty if no module that the program declares or imports has this name
     */
    @Nonnull
    Optional<ModuleBinding> lookupQualifiedModule(@Nonnull final List<String> name) {
        if (enclosing != null) {
            return enclosing.lookupQualifiedModule(name);
        }
        return Optional.ofNullable(qualifiedModules.get(name));
    }

    /**
     * Returns whether the given parts are the first parts of the fully qualified name of a module that the program
     * declares or imports before this point, or the whole name. Then a qualified name that starts with them can name
     * a member of that module.
     *
     * @param parts the first parts of a qualified name, in order
     * @return whether a fully qualified name in {@link #lookupQualifiedModule} starts with the parts
     */
    boolean startsQualifiedModuleName(@Nonnull final List<String> parts) {
        if (enclosing != null) {
            return enclosing.startsQualifiedModuleName(parts);
        }
        return qualifiedModules.keySet()
                .stream()
                .anyMatch(name -> name.size() >= parts.size() && name.subList(0, parts.size()).equals(parts));
    }

    /**
     * Returns the module that an import can name by the given fully qualified name: a module that the program
     * declares before this point, or a module of another file of the library, see {@link #root(Map)}.
     *
     * @param name the parts of the name, in order
     * @return the module, or empty if no module that an import can name has this name
     */
    @Nonnull
    Optional<ModuleBinding> lookupImportableModule(@Nonnull final List<String> name) {
        if (enclosing != null) {
            return enclosing.lookupImportableModule(name);
        }
        final ModuleBinding named = qualifiedModules.get(name);
        return Optional.ofNullable(named == null ? libraryModules.get(name) : named);
    }

    /**
     * Returns the module that a name of one or more parts names: a module of the program by its name,
     * {@code scan}, or a module that the program declares or imports by its fully qualified name,
     * {@code com.apple.scan}.
     */
    @Nonnull
    private Optional<ModuleBinding> lookupModule(@Nonnull final List<String> name) {
        if (name.size() == 1) {
            return lookupModule(name.get(0));
        }
        // a module hides a package of its name, and the members of a module are no modules
        if (lookupModule(name.get(0)).isPresent()) {
            return Optional.empty();
        }
        return lookupQualifiedModule(name);
    }

    /**
     * Imports the members of a module that have the given name into the outermost scope, under the given name: the
     * type of the name, all functions of the name, and the symbolic operators of these functions, as
     * {@code import com.apple.scan.range} does. The outermost scope then holds the bindings of the module, so a
     * reference through the import refers to the member itself, and a call of an imported overloaded function can
     * choose each variant of its block. The names are names of the top level, so a type name must be new there, and
     * no name can be the name of a module. The imported functions are added to the functions of the name at the top
     * level, unless two of them have the same labels, see {@link #declareCallee}. The module is then also available
     * by its fully qualified name.
     *
     * @param module the module
     * @param member the simple name of the members in the module, which has a type or a function of this name
     * @param name the name of the members in the outermost scope: their own name, or the name that the import gives
     *        them
     */
    void importMember(@Nonnull final ModuleBinding module, @Nonnull final String member,
                      @Nonnull final String name) {
        if (enclosing != null) {
            enclosing.importMember(module, member, name);
            return;
        }
        final Optional<NamedType> type = module.memberType(member);
        final Optional<FunctionsBinding> functions = module.memberFunctions(member);
        Preconditions.checkArgument(type.isPresent() || functions.isPresent(), IMPORT_MEMBER);
        type.ifPresent(memberType -> declareNamedType(name, memberType));
        functions.ifPresent(memberFunctions -> memberFunctions.functions().forEach(memberFunction -> {
            declareCallee(name, memberFunction);
            // a symbolic operator keeps its symbol, which a renaming does not change
            module.symbolicOperators.forEach((symbol, callee) -> {
                if (callee.equals(memberFunction)) {
                    declareSymbolicOperator(symbol, memberFunction);
                }
            });
        }));
        qualifiedModules.putIfAbsent(module.module().fullyQualifiedName(), module);
    }

    /**
     * Imports every member of a module into the outermost scope, each under its own name, as
     * {@code import com.apple.scan.*} does. An import names a module that the program declares before the import, or
     * a module of another file, so the block of the module is complete, and the import gets all members. The module is
     * then also available by its fully qualified name.
     *
     * @param module the module
     */
    void importAllMembers(@Nonnull final ModuleBinding module) {
        if (enclosing != null) {
            enclosing.importAllMembers(module);
            return;
        }
        // a name of a type and a function is imported once, with both
        final ImmutableSet<String> members = ImmutableSet.<String>builder()
                .addAll(module.namedTypes.keySet())
                .addAll(module.values.keySet())
                .build();
        members.forEach(member -> importMember(module, member, member));
        qualifiedModules.putIfAbsent(module.module().fullyQualifiedName(), module);
    }

    /**
     * Makes a module available by a name in the outermost scope, as {@code import com.apple.Logic} does with the own
     * name of the module, and {@code import com.apple.scan as s} with another name. The module is then also
     * available by its fully qualified name. If the program declares the module, its own name is in scope already,
     * and an import of the module under its own name changes nothing.
     *
     * @param module the module
     * @param name the name of the module in the outermost scope, which must be new there among the modules, and
     *        which no type, function, or variable of the top level can have
     */
    void importModule(@Nonnull final ModuleBinding module, @Nonnull final String name) {
        if (enclosing != null) {
            enclosing.importModule(module, name);
            return;
        }
        if (module.equals(modules.get(name))) {
            return;
        }
        Preconditions.checkArgument(!namedTypes.containsKey(name) && !values.containsKey(name), MODULE_NAME_CLASH);
        Preconditions.checkArgument(!modules.containsKey(name) && importedModules.putIfAbsent(name, module) == null,
                "a name can be declared only once in a scope");
        qualifiedModules.putIfAbsent(module.module().fullyQualifiedName(), module);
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
     *        module
     * @param type the type of the variable, which can contain variables of the inference of this scope
     */
    void declareVariable(@Nonnull final String name, @Nonnull final TypeInference.Term type) {
        declare(name, new VariableBinding(type, inference, false));
    }

    /**
     * Declares the variable of a var in this scope, see {@link #declareVariable}. An assignment can give the variable
     * a new value, see {@link VariableBinding#isVar()}.
     *
     * @param name the name of the variable
     * @param type the type of the variable, which can contain variables of the inference of this scope
     */
    void declareVar(@Nonnull final String name, @Nonnull final TypeInference.Term type) {
        declare(name, new VariableBinding(type, inference, true));
    }

    /**
     * Returns whether the newest value of the given name is a var of a body around the current one: whether the
     * lookup leaves the scope of a function, a closure, or a stream block before it finds the var. Such a body can run
     * when the body around it does not run, and a closure copies the values that it uses when the program creates it,
     * so it cannot use a var of the body around it.
     *
     * @param name the name of the var
     * @return {@code true} if the name stands for a var that a body around the current one declares
     */
    boolean isVarOfEnclosingBody(@Nonnull final String name) {
        boolean leftBody = false;
        for (Scope current = this; current != null; current = current.enclosing) {
            final Binding binding = current.values.get(name);
            if (binding != null) {
                return leftBody && binding instanceof VariableBinding variable && variable.isVar();
            }
            leftBody = leftBody || current.isBody;
        }
        return false;
    }

    /**
     * Returns whether the newest value of the given name is declared outside of a scope around the current one: in the
     * scope that encloses the boundary, or further out. A template uses this for its rule that its body uses no
     * variables of the body around it, see {@link com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment}.
     *
     * @param name the name of the value
     * @param boundary a scope around the current one, or the current one itself
     * @return {@code true} if the scope that declares the value is outside of the boundary
     */
    boolean isDeclaredOutside(@Nonnull final String name, @Nonnull final Scope boundary) {
        boolean passedBoundary = false;
        for (Scope current = this; current != null; current = current.enclosing) {
            if (current.values.containsKey(name)) {
                return passedBoundary;
            }
            passedBoundary = passedBoundary || current == boundary;
        }
        return false;
    }

    /**
     * Declares a function in this scope. A function is declared once its definition is built, so that a reference to it
     * can refer to the definition; its body therefore cannot call it. The scope can declare other functions of the name
     * with other labels, see {@link FunctionsBinding}.
     *
     * @param function the definition or declaration of the function, whose name this scope must not declare as a
     *        variable, nor as a function with the same labels, and the outermost scope not as a module
     * @return the binding of the function
     */
    @Nonnull
    FunctionBinding declareFunction(@Nonnull final IFunctionFragment function) {
        final FunctionBinding binding = new FunctionBinding(function);
        declareCallee(function.name(), binding);
        return binding;
    }

    /**
     * Declares an overloaded function in this scope. Its variants are declared after it, in this scope, see
     * {@link #declareVariant}. This scope must be at the top level of a program or in a module, see
     * {@link #isTopLevelOrModule}.
     *
     * @param function the overloaded function, whose name this scope must not declare yet, and the outermost scope not
     *        as a module
     * @return the binding of the function, which collects its variants
     * @throws IllegalArgumentException if this scope is a block, see {@link #OVERLOADED_FUNCTION_PLACE}
     */
    @Nonnull
    OverloadedFunctionBinding declareOverloadedFunction(@Nonnull final IOverloadedFunctionFragment function) {
        Preconditions.checkArgument(isTopLevelOrModule(), OVERLOADED_FUNCTION_PLACE);
        final OverloadedFunctionBinding binding = new OverloadedFunctionBinding(function);
        declareCallee(function.name(), binding);
        return binding;
    }

    /**
     * Returns the function of the given name and labels that this scope declares, also an overloaded one. The scope of
     * a statement looks in the scope that encloses it, which its declarations go to.
     *
     * @param name the name of the function
     * @param labels the labels of its parameters, see {@link IFunctionFragment#labels}
     * @return the function, or empty if this scope declares no function of this name and these labels
     */
    @Nonnull
    Optional<CalleeBinding> declaredFunction(@Nonnull final String name, @Nonnull final List<String> labels) {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            return Objects.requireNonNull(enclosing).declaredFunction(name, labels);
        }
        return values.get(name) instanceof FunctionsBinding functions ? functions.function(labels) : Optional.empty();
    }

    /**
     * Returns the binding of an overloaded function that this scope declares. Only in that scope can a variant of the
     * function be declared.
     *
     * @param function the overloaded function
     * @return the binding, or empty if this scope does not declare the overloaded function
     */
    @Nonnull
    Optional<OverloadedFunctionBinding> overloadedFunction(@Nonnull final IOverloadedFunctionFragment function) {
        return declaredFunction(function.name(), IFunctionFragment.labels(function.parameters()))
                .filter(OverloadedFunctionBinding.class::isInstance)
                .map(OverloadedFunctionBinding.class::cast)
                .filter(binding -> binding.function().equals(function));
    }

    /**
     * Declares a variant of an overloaded function that this scope declares. The variants are in the block of the
     * overloaded function, so the scope of the block declares them, and a call can select a variant once the block
     * is complete.
     *
     * @param variant the variant, which must be a variant of an overloaded function of this scope, with a key that no
     *        other variant of that function has
     */
    void declareVariant(@Nonnull final IFunctionFragment variant) {
        final IOverloadedFunctionFragment overloadedFunction = variant.variant()
                .orElseThrow(() -> new IllegalArgumentException("only a variant can be declared as a variant"))
                .overloadedFunction();
        final OverloadedFunctionBinding binding = overloadedFunction(overloadedFunction)
                .orElseThrow(() -> new IllegalArgumentException("the scope of an overloaded function declares its "
                        + "variants"));
        binding.addVariant(variant);
        if (IFunctionTemplateFragment.isInferredResultType(variant.resultType())) {
            binding.infersResultTypes = true;
        }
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
        checkNoModuleNamed(name);
        Preconditions.checkArgument(values.putIfAbsent(name, binding) == null, NAME_DECLARED_TWICE);
    }

    /**
     * Declares a function or an overloaded function in this scope among the functions of its name, see
     * {@link FunctionsBinding}. A variable of the name in this scope is an error, and so is a function of the name with
     * the same labels.
     */
    private void declareCallee(@Nonnull final String name, @Nonnull final CalleeBinding callee) {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            Objects.requireNonNull(enclosing).declareCallee(name, callee);
            return;
        }
        checkNoModuleNamed(name);
        final Binding binding = values.computeIfAbsent(name, FunctionsBinding::new);
        Preconditions.checkArgument(binding instanceof FunctionsBinding, NAME_DECLARED_TWICE);
        ((FunctionsBinding)binding).add(callee);
    }

    /**
     * Checks that this scope declares no module of the given name. Only the outermost scope declares modules, so
     * the check rejects a type, a function, or a variable with the name of a module only at the top level.
     */
    private void checkNoModuleNamed(@Nonnull final String name) {
        Preconditions.checkArgument(!modules.containsKey(name) && !importedModules.containsKey(name),
                MODULE_NAME_CLASH);
    }

    /**
     * Declares an extern type in this scope.
     *
     * @param declaration the declaration of the type, whose name this scope must not declare yet as a type, and the
     *        outermost scope not as a module
     */
    void declareExternType(@Nonnull final ITypeDeclarationFragment declaration) {
        declareNamedType(declaration.name(), new NamedType(new IExternType(declaration, false), null, null));
    }

    /**
     * Declares a type alias in this scope, so that a type that names the alias is the type that the alias stands for,
     * with the type arguments of the use for a generic alias, see {@link ITypeAliasFragment#instantiate}.
     *
     * @param alias the type alias, whose name this scope must not declare yet as a type, and the outermost scope not as
     *        a module
     */
    void declareTypeAlias(@Nonnull final ITypeAliasFragment alias) {
        declareNamedType(alias.name(), NamedType.of(alias));
    }

    /**
     * Declares a type alias of the block of a module, whose type the checker reads when a use first needs it, see
     * {@link LazyTypeAlias}.
     *
     * @param name the name of the alias, which this scope must not declare yet as a type
     * @param alias the alias, which reads its type on first use
     */
    void declareLazyTypeAlias(@Nonnull final String name, @Nonnull final LazyTypeAlias alias) {
        declareNamedType(name, new NamedType(null, null, alias));
    }

    private void declareNamedType(@Nonnull final String name, @Nonnull final NamedType type) {
        if (isStatement) {
            // the scope of a statement always has an enclosing scope
            Objects.requireNonNull(enclosing).declareNamedType(name, type);
            return;
        }
        checkNoModuleNamed(name);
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
        return lookupType(name, ImmutableList.of());
    }

    /**
     * Returns the type of the given name with type arguments, as {@link #lookupType(String)} does: a generic type
     * alias stands for its type with the type arguments, see {@link ITypeAliasFragment#instantiate}.
     *
     * @param name the name of the type
     * @param typeArguments the type arguments of the use, one for each type parameter of a generic type alias, and none
     *        for the other types
     * @return the type, or empty if no type of this name is in scope
     * @throws IllegalArgumentException if the type arguments do not fit the type that the name stands for
     */
    @Nonnull
    Optional<IType> lookupType(@Nonnull final String name, @Nonnull final List<IType> typeArguments) {
        final IType instanceType = instanceTypes.get(name);
        if (instanceType != null) {
            Preconditions.checkArgument(typeArguments.isEmpty(), TYPE_ARGUMENTS_OF_ALIAS_ONLY);
            return Optional.of(instanceType);
        }
        final IGenericType typeParameter = typeParameters.get(name);
        if (typeParameter != null) {
            Preconditions.checkArgument(typeArguments.isEmpty(), TYPE_ARGUMENTS_OF_ALIAS_ONLY);
            return Optional.of(typeParameter);
        }
        final NamedType namedType = namedTypes.get(name);
        if (namedType != null) {
            return Optional.of(namedType.instantiate(typeArguments));
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupType(name, typeArguments);
    }

    /**
     * Returns the type of the given name of one or more parts. A name of one part is a type in scope, see
     * {@link #lookupType(String)}. A name of more parts is a type that is a member of a module: {@code scan.range}
     * is the member {@code range} of the module {@code scan}, and {@code com.apple.scan.range} is the same member,
     * named with the fully qualified name of the module, which the program must declare or import. As in Java, the
     * name of a module hides the name of a package: if a module has the name of the first part, the second part is
     * a member of that module. Other types do not hide a module, since they have no members.
     *
     * @param name the parts of the name, in order
     * @return the type, or empty if the name names no type
     */
    @Nonnull
    Optional<IType> lookupType(@Nonnull final List<String> name) {
        return lookupType(name, ImmutableList.of());
    }

    /**
     * Returns the type of the given name of one or more parts with type arguments, as {@link #lookupType(List)} does:
     * a generic type alias stands for its type with the type arguments, see {@link ITypeAliasFragment#instantiate}.
     *
     * @param name the parts of the name, in order
     * @param typeArguments the type arguments of the use, one for each type parameter of a generic type alias, and none
     *        for the other types
     * @return the type, or empty if the name names no type
     * @throws IllegalArgumentException if the type arguments do not fit the type that the name stands for
     */
    @Nonnull
    Optional<IType> lookupType(@Nonnull final List<String> name, @Nonnull final List<IType> typeArguments) {
        final String member = Iterables.getLast(name);
        if (name.size() == 1) {
            return lookupType(member, typeArguments);
        }
        return lookupModule(name.subList(0, name.size() - 1))
                .flatMap(binding -> binding.memberType(member))
                .map(memberType -> memberType.instantiate(typeArguments));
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
        if (instanceTypes.containsKey(name)) {
            // in a template instance, the name of a type parameter stands for a concrete type
            return Optional.empty();
        }
        final IGenericType typeParameter = typeParameters.get(name);
        if (typeParameter != null) {
            return Optional.of(typeParameter);
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupTypeParameter(name);
    }

    /**
     * Returns whether this scope or an enclosing scope declares a type parameter. Then a statement in this scope can
     * contain a dependent call, see {@link TypeInference#DEPENDENT}. The scope of a template instance declares no type
     * parameter, because the names of the type parameters of the template stand for concrete types in it. A template
     * instance of a function in the body of a generic function is in the scope of that body, so the type parameters of
     * the enclosing function still count.
     *
     * @return {@code true} if a type parameter is in scope
     */
    boolean hasTypeParameters() {
        return !typeParameters.isEmpty() || (enclosing != null && enclosing.hasTypeParameters());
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
     * Returns the functions of the given name that this scope declares or, if it declares none, the nearest enclosing
     * scope that declares functions of the name. Unlike {@link #lookupValue}, the lookup skips variables of the name: a
     * dot call, {@code x.f(1)}, calls a function, so a variable {@code f} must not hide the function there.
     *
     * @param name the name of the functions
     * @return the functions of the name in that scope, or empty if no function of this name is in scope
     */
    @Nonnull
    Optional<FunctionsBinding> lookupFunction(@Nonnull final String name) {
        if (values.get(name) instanceof FunctionsBinding functions) {
            return Optional.of(functions);
        }
        return enclosing == null ? Optional.empty() : enclosing.lookupFunction(name);
    }

    /**
     * What the name of a value stands for in a scope: a variable, or the functions of the name, see
     * {@link FunctionsBinding}.
     */
    sealed interface Binding permits VariableBinding, FunctionsBinding {
    }

    /**
     * What a call can call: a function, or an overloaded function, whose call calls one of its variants.
     */
    sealed interface CalleeBinding permits FunctionBinding, OverloadedFunctionBinding {
        /**
         * Returns the parameters of the function, with their labels.
         *
         * @return the parameters in order
         */
        @Nonnull
        List<IFunctionDefinitionFragment.Parameter> parameters();

        /**
         * Returns the full name of the function, see {@link IFunctionFragment#fullName(String, List)}.
         *
         * @return the name and the labels of the function, as in {@code f(x:)}
         */
        @Nonnull
        String fullName();
    }

    /**
     * The functions of one name that a scope declares, also overloaded ones, by the labels of their parameters, see
     * {@link IFunctionFragment#labels}. As in Swift, a scope can declare several functions of a name if their labels
     * differ, so their full names differ: {@code f(x:)} and {@code f(y:)}. A call chooses one of them by its labels and
     * the number of its arguments, see {@code FrlIrFragmentVisitor}. The nearest scope that declares functions of the
     * name gives all of them, so these functions hide the functions of the name in the scopes around it. The functions
     * are added as the statements of the scope are inferred, so the binding is a mutable part of the scope.
     */
    static final class FunctionsBinding implements Binding {
        @Nonnull
        private final String name;
        @Nonnull
        private final Map<List<String>, CalleeBinding> functions = new LinkedHashMap<>();

        private FunctionsBinding(@Nonnull final String name) {
            this.name = name;
        }

        /**
         * Returns the name of the functions.
         *
         * @return the name
         */
        @Nonnull
        String name() {
            return name;
        }

        /**
         * Returns the functions of the name.
         *
         * @return the functions in the order of their declaration
         */
        @Nonnull
        ImmutableList<CalleeBinding> functions() {
            return ImmutableList.copyOf(functions.values());
        }

        /**
         * Returns the function of the name whose parameters have the given labels.
         *
         * @param labels the labels, as {@link IFunctionFragment#labels} gives them
         * @return the function, or empty if no function of the name has these labels
         */
        @Nonnull
        Optional<CalleeBinding> function(@Nonnull final List<String> labels) {
            return Optional.ofNullable(functions.get(labels));
        }

        private void add(@Nonnull final CalleeBinding function) {
            Preconditions.checkArgument(
                    functions.putIfAbsent(IFunctionFragment.labels(function.parameters()), function) == null,
                    "a scope can declare a function of a name and of labels only once");
        }
    }

    /**
     * A variable, the variable of a let, of a var, or a parameter, with its type.
     *
     * @param type the type of the variable
     * @param owner the inference of the scope that declares the variable, which the type is a term of, or {@code null}
     *        if the type is known
     * @param isVar whether the variable is the variable of a var, which an assignment can give a new value
     */
    record VariableBinding(@Nonnull TypeInference.Term type, @Nullable TypeInference owner, boolean isVar)
            implements Binding {
    }

    /**
     * The kinds of loops that a break or a continue without a value can belong to.
     */
    enum LoopKind {
        /**
         * No loop: a break or a continue without a value cannot be here.
         */
        NONE,
        /**
         * A for loop.
         */
        FOR,
        /**
         * A while loop.
         */
        WHILE,
        /**
         * The value case of a consume without a state.
         */
        CONSUME,
        /**
         * The value case of a consume with a state, whose continue needs the next state.
         */
        CONSUME_WITH_STATE
    }

    /**
     * A function, held by its definition or its declaration, which a reference to the function refers to. In the block
     * of a module, the checker declares each function before it checks the body, so that each member can refer to each
     * other member: until then, the binding holds a declaration with the signature of the function, see
     * {@link #define}.
     */
    static final class FunctionBinding implements CalleeBinding {
        @Nonnull
        private IFunctionFragment function;

        /**
         * Creates the binding of a function.
         *
         * @param function the definition or declaration of the function, or the declaration of the signature of a
         *        function of a module whose body the checker has not checked yet
         */
        FunctionBinding(@Nonnull final IFunctionFragment function) {
            this.function = function;
        }

        /**
         * Returns the function.
         *
         * @return the definition or declaration of the function, or the declaration of its signature, see
         *         {@link FunctionBinding}
         */
        @Nonnull
        IFunctionFragment function() {
            return function;
        }

        /**
         * Replaces the declaration of the signature of a function of a module with the function, once the checker has
         * checked the body, see {@link FunctionBinding}.
         *
         * @param defined the function: its definition, or the template that it is
         * @throws IllegalArgumentException if the function has another name or another type than the declaration
         */
        void define(@Nonnull final IFunctionFragment defined) {
            Preconditions.checkArgument(defined.name().equals(function.name()) && hasSignatureOf(defined, function),
                    "a function of a module is defined with the signature of its declaration");
            this.function = defined;
        }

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

        @Nonnull
        @Override
        public List<IFunctionDefinitionFragment.Parameter> parameters() {
            return function.parameters();
        }

        @Nonnull
        @Override
        public String fullName() {
            return function.fullName();
        }
    }

    /**
     * An overloaded function, with its variants. Step 1 of the block of the function adds all variants, see
     * {@code FrlIrFragmentVisitor.declareOverloadedBlock}, before the checker checks the body of a variant or a
     * statement after the block. So a call can choose each variant of the block, see {@link #variants()}.
     */
    static final class OverloadedFunctionBinding implements CalleeBinding {
        @Nonnull
        private final IOverloadedFunctionFragment function;
        @Nonnull
        private final List<IFunctionFragment> variants = new ArrayList<>();
        private boolean infersResultTypes;

        OverloadedFunctionBinding(@Nonnull final IOverloadedFunctionFragment function) {
            this.function = function;
        }

        @Nonnull
        @Override
        public List<IFunctionDefinitionFragment.Parameter> parameters() {
            return function.parameters();
        }

        @Nonnull
        @Override
        public String fullName() {
            return function.fullName();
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
         * Returns whether a variant of the function does not state its result type. A call of such a function has an
         * inference of its own, so the key and the arguments alone choose its variant, see
         * {@code FrlIrFragmentVisitor.separateCall}. This is a property of the text of the block, so it holds also
         * after the checker has inferred the result types of the variants.
         *
         * @return whether a variant of the function does not state its result type
         */
        boolean infersResultTypes() {
            return infersResultTypes;
        }

        /**
         * Adds a variant. No list of type arguments fits the keys of two variants of a function, see
         * {@link IOverloadedFunctionFragment.Variant#overlaps}, so a call with type arguments selects one variant at
         * most. For two concrete keys, this means that they are not equal. A pattern key such as {@code <[T]>} cannot
         * be next to a key such as {@code <[int]>}, which it fits too.
         */
        private void addVariant(@Nonnull final IFunctionFragment variant) {
            final IOverloadedFunctionFragment.Variant key = variantPart(variant);
            for (final IFunctionFragment other : variants) {
                final IOverloadedFunctionFragment.Variant otherKey = variantPart(other);
                if (key.typeParameters().isEmpty() && otherKey.typeParameters().isEmpty()) {
                    Preconditions.checkArgument(!key.typeArguments().equals(otherKey.typeArguments()),
                            "two variants of an overloaded function cannot have the same type arguments");
                } else {
                    Preconditions.checkArgument(!key.overlaps(otherKey),
                            "no list of type arguments can fit the keys of two variants of an overloaded function");
                }
            }
            variants.add(variant);
        }

        /**
         * Replaces the declaration of the signature of a variant of a module with the variant, once the checker has
         * checked the body, see {@link FunctionBinding#define}.
         *
         * @param declared the declaration of the signature of the variant, which this function has
         * @param defined the variant: its definition, or the template that it is
         * @throws IllegalArgumentException if this function has no such variant
         */
        void replaceVariant(@Nonnull final IFunctionFragment declared, @Nonnull final IFunctionFragment defined) {
            final int index = variants.indexOf(declared);
            Preconditions.checkArgument(index >= 0 && hasSignatureOf(defined, declared),
                    "a variant of a module is defined with the signature of its declaration");
            variants.set(index, defined);
        }

        @Nonnull
        private static IOverloadedFunctionFragment.Variant variantPart(@Nonnull final IFunctionFragment variant) {
            // only variants are added
            return variant.variant().orElseThrow();
        }
    }

    /**
     * A module of the program, with the tables of its members: the types, the values, and the symbolic operators of
     * its functions. Like the tables of a scope, they are filled as the statements of the program are inferred, so a
     * binding is a mutable part of the outermost scope. Every scope of the module, see {@link #enterModule}, declares
     * into the same tables. A library gives the binding of a module to the files after the file of the module, which
     * the library checks first, so these files see every member of the module.
     */
    static final class ModuleBinding {
        @Nonnull
        private final IModuleFragment module;
        @Nonnull
        private final Map<String, NamedType> namedTypes = new LinkedHashMap<>();
        @Nonnull
        private final Map<String, Binding> values = new LinkedHashMap<>();
        @Nonnull
        private final Map<SymbolicOperator, CalleeBinding> symbolicOperators = new EnumMap<>(SymbolicOperator.class);

        ModuleBinding(@Nonnull final IModuleFragment module) {
            this.module = module;
        }

        /**
         * Returns the module.
         *
         * @return the module, which every member records
         */
        @Nonnull
        IModuleFragment module() {
            return module;
        }

        /**
         * Returns the type of the given name that is a member of the module: an extern type or a type alias, see
         * {@link NamedType}.
         *
         * @param name the simple name of the member
         * @return the type, or empty if the module has no type of this name
         */
        @Nonnull
        private Optional<NamedType> memberType(@Nonnull final String name) {
            return Optional.ofNullable(namedTypes.get(name));
        }

        /**
         * Returns the functions of the given name that are members of the module, also overloaded ones.
         *
         * @param name the simple name of the members
         * @return the functions, or empty if the module has no function of this name
         */
        @Nonnull
        Optional<FunctionsBinding> memberFunctions(@Nonnull final String name) {
            // the members of a module are types and functions, so its values are functions
            return values.get(name) instanceof FunctionsBinding functions ? Optional.of(functions) : Optional.empty();
        }
    }

    /**
     * What the name of a type stands for in a scope or in a module: an extern type or the type of a type alias without
     * type parameters, which a use names without type arguments, or a generic type alias, whose use gives its type
     * arguments.
     *
     * @param type the extern type or the type of the alias; for a generic alias, its type in terms of its type
     *        parameters
     * @param genericAlias the generic type alias, or {@code null} for the other named types
     */
    private record NamedType(@Nullable IType type, @Nullable ITypeAliasFragment genericAlias,
                             @Nullable LazyTypeAlias lazyAlias) {
        @Nonnull
        static NamedType of(@Nonnull final ITypeAliasFragment alias) {
            return new NamedType(alias.type(), alias.typeParameters().isEmpty() ? null : alias, null);
        }

        /**
         * Returns the type that a use of the name stands for, with the type arguments of the use.
         *
         * @throws IllegalArgumentException if the type arguments do not fit the type
         */
        @Nonnull
        IType instantiate(@Nonnull final List<IType> typeArguments) {
            if (lazyAlias != null) {
                return of(lazyAlias.alias()).instantiate(typeArguments);
            }
            if (genericAlias != null) {
                return genericAlias.instantiate(typeArguments);
            }
            Preconditions.checkArgument(typeArguments.isEmpty(), TYPE_ARGUMENTS_OF_ALIAS_ONLY);
            return Objects.requireNonNull(type);
        }
    }

    /**
     * A type alias of the block of a module, whose type the checker reads when a use first needs it: a member of a
     * module can name a type alias that comes after it. The alias keeps the type once it has read it. A type alias
     * whose type needs the alias itself, directly or through other type aliases, would need its type before it has
     * it, see {@link #TYPE_ALIAS_CYCLE}.
     */
    static final class LazyTypeAlias {
        @Nonnull
        private final Supplier<ITypeAliasFragment> reader;
        @Nullable
        private ITypeAliasFragment alias;
        private boolean isReading;

        /**
         * Creates a type alias whose type a reader reads on first use.
         *
         * @param reader reads the type of the alias, in the scope of the module, and builds the alias
         */
        LazyTypeAlias(@Nonnull final Supplier<ITypeAliasFragment> reader) {
            this.reader = reader;
        }

        /**
         * Returns the type alias, which the reader reads on the first call.
         *
         * @return the type alias
         * @throws IllegalArgumentException if the type of the alias needs the alias itself, see
         *         {@link LazyTypeAlias}
         */
        @Nonnull
        // the reader can call this method again, which reads the field that the method sets, which PMD does not see
        @SuppressWarnings("PMD.UnusedAssignment")
        ITypeAliasFragment alias() {
            if (alias == null) {
                Preconditions.checkArgument(!isReading, TYPE_ALIAS_CYCLE);
                isReading = true;
                try {
                    alias = reader.get();
                } finally {
                    isReading = false;
                }
            }
            return alias;
        }
    }

    /**
     * The function or the closure that a return leaves: the term of its result type, which is the context of the value
     * of a return, and whether a return with a value was inferred. The latter decides the result type of a closure
     * that does not state it: a body that is not a single expression returns {@code void} unless a return has a value.
     *
     * <p>The target of a function that does not state its result type has no term of its result type. It collects
     * the values of the returns instead, see {@link ReturnValues}: the checker infers the result type from them before
     * it checks the body with that result type.</p>
     */
    static final class ReturnTarget {
        @Nullable
        private final TypeInference.Term resultType;
        @Nullable
        private final ReturnValues values;
        private boolean returnsValue;

        /**
         * Creates the target of the returns of a body.
         *
         * @param resultType the term of the result type of the function or the closure
         */
        ReturnTarget(@Nonnull final TypeInference.Term resultType) {
            this.resultType = resultType;
            this.values = null;
        }

        /**
         * Creates the target of the returns of the body of a function that does not state its result type, for a
         * probe of the body that collects the values of the returns.
         *
         * @param values the values of the returns, which the probe collects
         */
        ReturnTarget(@Nonnull final ReturnValues values) {
            this.resultType = null;
            this.values = values;
        }

        /**
         * {@return the term of the result type of the function or the closure}
         *
         * @throws IllegalStateException if the target collects the values of the returns, see {@link #values()}
         */
        @Nonnull
        TypeInference.Term resultType() {
            Preconditions.checkState(resultType != null, "the target collects the values of the returns");
            return resultType;
        }

        /**
         * {@return the values of the returns that this target collects, or {@code null} if it has the term of the
         * result type}
         */
        @Nullable
        ReturnValues values() {
            return values;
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

    /**
     * The values of the returns of a function that does not state its result type, which a probe of its body collects.
     * The result type of the function is the common type of the values that have a type of their own, see
     * {@code FrlIrFragmentVisitor.inferredResultType}: names, calls, field accesses, operations, and nullable
     * conversions. A {@code null} makes the result type nullable. The other values, such as literals and constructors,
     * take the result type as their context when the checker checks the body again. Only if no value has a type of its
     * own, a second probe collects the types that these values have without a context, as in a {@code let}.
     */
    static final class ReturnValues {
        private final boolean infersContextValues;
        @Nonnull
        private final List<TypeInference.Term> ownTypes = new ArrayList<>();
        @Nonnull
        private final List<TypeInference.Term> contextValueTypes = new ArrayList<>();
        private boolean returnsNull;
        private boolean returnsContextValue;
        private boolean returnsNoValue;

        /**
         * Creates the collection of the values of the returns of one probe.
         *
         * @param infersContextValues whether the probe infers the values without a type of their own without a
         *        context; the first probe does not, so that such a value cannot fail for the lack of a context
         */
        ReturnValues(final boolean infersContextValues) {
            this.infersContextValues = infersContextValues;
        }

        /**
         * {@return whether the probe infers the values without a type of their own without a context}
         */
        boolean infersContextValues() {
            return infersContextValues;
        }

        /**
         * Records a value with a type of its own.
         *
         * @param type the term of the type of the value, which is resolved after the probe
         */
        void addOwnType(@Nonnull final TypeInference.Term type) {
            ownTypes.add(type);
        }

        /**
         * Records a value without a type of its own, which the probe infers without a context, see
         * {@link #infersContextValues()}.
         *
         * @param type the term of the type of the value without a context, which is resolved after the probe
         */
        void addContextValueType(@Nonnull final TypeInference.Term type) {
            contextValueTypes.add(type);
        }

        /**
         * Records a value without a type of its own, which the probe does not infer.
         */
        void addContextValue() {
            returnsContextValue = true;
        }

        /**
         * Records a return of {@code null}.
         */
        void addNull() {
            returnsNull = true;
        }

        /**
         * Records a return without a value.
         */
        void addNoValue() {
            returnsNoValue = true;
        }

        /**
         * {@return the terms of the types of the values with a type of their own, in the order of the text}
         */
        @Nonnull
        List<TypeInference.Term> ownTypes() {
            return ownTypes;
        }

        /**
         * {@return the terms of the types of the values without a type of their own, inferred without a context}
         */
        @Nonnull
        List<TypeInference.Term> contextValueTypes() {
            return contextValueTypes;
        }

        /**
         * {@return whether a return gives {@code null}}
         */
        boolean returnsNull() {
            return returnsNull;
        }

        /**
         * {@return whether a return gives a value without a type of its own, other than {@code null}}
         */
        boolean returnsContextValue() {
            return returnsContextValue || !contextValueTypes.isEmpty();
        }

        /**
         * {@return whether a return gives a value}
         */
        boolean returnsValue() {
            return !ownTypes.isEmpty() || returnsNull || returnsContextValue();
        }

        /**
         * {@return whether a return gives no value}
         */
        boolean returnsNoValue() {
            return returnsNoValue;
        }
    }
}
