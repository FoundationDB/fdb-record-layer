/*
 * ScopeTest.java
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

import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IExternType;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IModuleFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITypeAliasFragment;
import com.apple.foundationdb.record.ir.fragments.ITypeDeclarationFragment;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link Scope}: what a scope declares is visible there and in the scopes it encloses, leaving a scope drops
 * what it declared, and a scope carries the inference that types its expressions, the package of the program, and the
 * element type of the stream that a yield adds to. An overloaded function collects the variants that its scope
 * declares after it, and symbolic operators are scoped as names are. The outermost scope holds the modules, each
 * with the tables of its members, which the scopes of the module declare into, and the names that imports add.
 */
class ScopeTest {
    private static final IGenericType T = new IGenericType("T", false);
    private static final IGenericType U = new IGenericType("U", false);
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final TypeInference.Term INT_TERM = TypeInference.known(INT);
    private static final TypeInference.Term STRING_TERM = TypeInference.known(STRING);
    private static final IFunctionDeclarationFragment IDENTITY = function("f", T);
    private static final ITypeDeclarationFragment RANGE =
            new ITypeDeclarationFragment("range", ImmutableList.of(), null);
    private static final IOverloadedFunctionFragment OVERLOADED_ID = new IOverloadedFunctionFragment("id",
            ImmutableList.of(T), ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", T)),
            ImmutableList.of());

    @Test
    void lookupTypeParameterDeclaredInEnclosingScopeFindsDeclaration() {
        final Scope outer = Scope.root().enterFunction(ImmutableList.of(T));
        final Scope inner = outer.enterFunction(ImmutableList.of(U));
        assertThat(inner.lookupTypeParameter("T")).containsSame(T);
        assertThat(inner.lookupTypeParameter("U")).containsSame(U);
        assertThat(outer.lookupTypeParameter("U")).isEmpty();
        assertThat(inner.exit().lookupTypeParameter("U")).isEmpty();
    }

    @Test
    void enterFunctionTypeParameterOfEnclosingScopeFails() {
        // type parameters compare by name, so an inner T would be the same type as the outer one
        final Scope outer = Scope.root().enterFunction(ImmutableList.of(T));
        assertThatThrownBy(() -> outer.enterFunction(ImmutableList.of(new IGenericType("T", false))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outer.enterBlock().enterFunction(ImmutableList.of(new IGenericType("T", false))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void enterFunctionDuplicateTypeParameterFails() {
        assertThatThrownBy(() -> Scope.root().enterFunction(ImmutableList.of(T, new IGenericType("T", false))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lookupTypeFindsTypeParametersAndExternTypes() {
        final Scope outer = Scope.root();
        outer.declareExternType(RANGE);
        final Scope inner = outer.enterFunction(ImmutableList.of(T)).enterBlock();
        // an extern type is the type of its declaration, which a lookup returns without nullability
        assertThat(inner.lookupType("range")).contains(new IExternType(RANGE, false));
        assertThat(inner.lookupType("T")).containsSame(T);
        assertThat(inner.lookupType("U")).isEmpty();
        assertThat(outer.lookupType("T")).isEmpty();
    }

    @Test
    void declareExternTypeInnerDeclarationHidesOuterTypes() {
        final ITypeDeclarationFragment innerT = new ITypeDeclarationFragment("T", ImmutableList.of(), null);
        final Scope function = Scope.root().enterFunction(ImmutableList.of(T));
        final Scope body = function.enterBlock();
        body.declareExternType(innerT);
        // an extern type refers to its declaration, so it can hide a type parameter without ambiguity
        assertThat(body.lookupType("T")).contains(new IExternType(innerT, false));
        assertThat(body.exit().lookupType("T")).containsSame(T);
    }

    @Test
    void declareExternTypeTwiceInOneScopeFails() {
        final Scope scope = Scope.root();
        scope.declareExternType(RANGE);
        assertThatThrownBy(() -> scope.declareExternType(
                new ITypeDeclarationFragment("range", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
        // nor can a scope declare an extern type by the name of one of its type parameters
        final Scope function = Scope.root().enterFunction(ImmutableList.of(T));
        assertThatThrownBy(() -> function.declareExternType(
                new ITypeDeclarationFragment("T", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lookupTypeFindsTypeOfTypeAlias() {
        final IType nullableString = STRING.withNullability(true);
        final Scope outer = Scope.root();
        outer.declareTypeAlias(new ITypeAliasFragment("name", nullableString));
        final Scope inner = outer.enterFunction(ImmutableList.of(T)).enterBlock();
        // a type alias stands for its type, which can be nullable
        assertThat(inner.lookupType("name")).contains(nullableString);
        // an alias can hide a type parameter, which the lookup of type parameters still finds
        inner.declareTypeAlias(new ITypeAliasFragment("T", INT));
        assertThat(inner.lookupType("T")).contains(INT);
        assertThat(inner.lookupTypeParameter("T")).containsSame(T);
        assertThat(inner.exit().lookupType("T")).containsSame(T);
    }

    @Test
    void lookupTypeInstantiatesGenericTypeAlias() {
        final Scope scope = Scope.root();
        scope.declareTypeAlias(new ITypeAliasFragment("list", ImmutableList.of(T), new IArrayType(false, T), null));
        // a use gives the type arguments, which take the places of the type parameters, also by a qualified name
        assertThat(scope.lookupType("list", ImmutableList.of(INT))).contains(new IArrayType(false, INT));
        assertThat(scope.lookupType(ImmutableList.of("list"), ImmutableList.of(STRING)))
                .contains(new IArrayType(false, STRING));
        // a generic alias needs its type arguments, and the other types take none
        assertThatThrownBy(() -> scope.lookupType("list")).isInstanceOf(IllegalArgumentException.class);
        scope.declareExternType(RANGE);
        assertThatThrownBy(() -> scope.lookupType("range", ImmutableList.of(INT)))
                .isInstanceOf(IllegalArgumentException.class);
        final Scope function = scope.enterFunction(ImmutableList.of(U));
        assertThatThrownBy(() -> function.lookupType("U", ImmutableList.of(INT)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void declareTypeAliasNameOfTypeInOneScopeFails() {
        // extern types and type aliases share their names in a scope
        final Scope scope = Scope.root();
        scope.declareExternType(RANGE);
        scope.declareTypeAlias(new ITypeAliasFragment("row", INT));
        assertThatThrownBy(() -> scope.declareTypeAlias(new ITypeAliasFragment("range", INT)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> scope.declareTypeAlias(new ITypeAliasFragment("row", STRING)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> scope.declareExternType(new ITypeDeclarationFragment("row", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
        // nor can a scope declare an alias by the name of one of its type parameters
        final Scope function = Scope.root().enterFunction(ImmutableList.of(T));
        assertThatThrownBy(() -> function.declareTypeAlias(new ITypeAliasFragment("T", INT)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lookupValueDeclaredInEnclosingScopeFindsDeclaration() {
        final Scope outer = Scope.root();
        final Scope.FunctionBinding function = outer.declareFunction(IDENTITY);
        final Scope inner = outer.enterBlock();
        inner.declareVariable("x", INT_TERM);
        // a function is held by its declaration, which a reference to the function refers to
        assertThat(functions(inner.lookupValue("f"))).singleElement().isSameAs(function);
        assertThat(function.function()).isEqualTo(IDENTITY);
        assertThat(inner.lookupValue("x")).contains(new Scope.VariableBinding(INT_TERM, null, false));
        assertThat(outer.lookupValue("x")).isEmpty();
        assertThat(inner.exit().lookupValue("x")).isEmpty();
    }

    @Test
    void lookupValueInnerDeclarationHidesOuterOne() {
        final Scope outer = Scope.root();
        outer.declareVariable("x", INT_TERM);
        final Scope inner = outer.enterBlock();
        inner.declareVariable("x", STRING_TERM);
        assertThat(inner.lookupValue("x")).contains(new Scope.VariableBinding(STRING_TERM, null, false));
        assertThat(inner.exit().lookupValue("x")).contains(new Scope.VariableBinding(INT_TERM, null, false));
    }

    @Test
    void lookupFunctionSkipsVariablesOfName() {
        final Scope outer = Scope.root();
        final Scope.FunctionBinding function = outer.declareFunction(IDENTITY);
        final Scope inner = outer.enterBlock();
        inner.declareVariable("f", INT_TERM);
        // a dot call calls a function, so a variable of the name hides the function only from other lookups
        assertThat(functions(inner.lookupFunction("f"))).singleElement().isSameAs(function);
        assertThat(inner.lookupValue("f")).contains(new Scope.VariableBinding(INT_TERM, null, false));
        assertThat(Scope.root().lookupFunction("f")).isEmpty();
    }

    @Test
    void declareNameTwiceInOneScopeFails() {
        final Scope scope = Scope.root();
        scope.declareVariable("x", INT_TERM);
        scope.declareFunction(function("f", INT));
        // variables and functions share one namespace, and there is no overloading
        assertThatThrownBy(() -> scope.declareVariable("x", STRING_TERM)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> scope.declareVariable("f", INT_TERM)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> scope.declareFunction(function("x", T)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lookupTypeParameterValueIsNotTypeParameter() {
        // types and values have separate namespaces
        final Scope scope = Scope.root();
        scope.declareVariable("T", INT_TERM);
        scope.declareExternType(RANGE);
        scope.declareVariable("range", INT_TERM);
        assertThat(scope.lookupTypeParameter("T")).isEmpty();
        assertThat(scope.lookupType("range")).contains(new IExternType(RANGE, false));
        assertThat(scope.lookupValue("range")).contains(new Scope.VariableBinding(INT_TERM, null, false));
        assertThat(scope.enterFunction(ImmutableList.of(U)).lookupValue("U")).isEmpty();
    }

    @Test
    void inferenceClosureInheritsAndFunctionHasNone() {
        final TypeInference inference = new TypeInference();
        final Scope statement = Scope.root().enterStatement(inference);
        // the scope of a closure inherits the inference of its statement, the scope of a function has none
        assertThat(statement.enterClosure().inference()).isSameAs(inference);
        assertThat(statement.enterClosure().enterFunction(ImmutableList.of()).inference()).isNull();
        assertThat(statement.enterClosure().enterFunction(ImmutableList.of()).enterBlock().inference()).isNull();
        assertThat(Scope.root().inference()).isNull();
    }

    @Test
    void enterBlockWithoutInferenceStatementsOfBlockStartTheirOwn() {
        final TypeInference inference = new TypeInference();
        final Scope statement = Scope.root().enterStatement(inference);
        // a block of an if or a for joins the inference of its statement, unless that statement has an inference of
        // its own; the statements of the block then start their own
        assertThat(statement.enterBlock().inference()).isSameAs(inference);
        final Scope block = statement.enterBlockWithoutInference();
        assertThat(block.inference()).isNull();
        final TypeInference blockStatementInference = new TypeInference();
        assertThat(block.enterStatement(blockStatementInference).inference()).isSameAs(blockStatementInference);
        // the block runs as part of the block that its statement is in, so it keeps the element type of yields
        assertThat(statement.enterStream(INT_TERM).enterBlockWithoutInference().yieldElementType()).isSameAs(INT_TERM);
    }

    @Test
    void yieldElementTypeStreamSetsItAndClosuresAndFunctionsDropIt() {
        final TypeInference inference = new TypeInference();
        final Scope stream = Scope.root().enterStatement(inference).enterStream(INT_TERM);
        assertThat(stream.yieldElementType()).isSameAs(INT_TERM);
        // the statements of the stream block join the inference of its statement, as those of a closure do
        assertThat(stream.inference()).isSameAs(inference);
        // a block in the stream block inherits the element type, and a nested stream block has its own
        assertThat(stream.enterBlock().yieldElementType()).isSameAs(INT_TERM);
        assertThat(stream.enterStream(STRING_TERM).yieldElementType()).isSameAs(STRING_TERM);
        // a function or a closure can be called when the stream block is not running, so neither it nor its blocks
        // have an element type
        assertThat(stream.enterClosure().yieldElementType()).isNull();
        assertThat(stream.enterClosure().enterBlock().yieldElementType()).isNull();
        assertThat(stream.enterFunction(ImmutableList.of()).enterBlock().yieldElementType()).isNull();
        // a statement of a program is in no stream block
        assertThat(Scope.root().yieldElementType()).isNull();
        assertThat(Scope.root().enterStatement(new TypeInference()).yieldElementType()).isNull();
    }

    @Test
    void declareVariableInStatementScopeDeclaresInEnclosingScope() {
        final TypeInference inference = new TypeInference();
        final Scope block = Scope.root();
        final Scope statement = block.enterStatement(inference);
        statement.declareVariable("x", INT_TERM);
        statement.declareFunction(IDENTITY);
        statement.declareExternType(RANGE);
        statement.declareTypeAlias(new ITypeAliasFragment("row", INT));
        // what a statement declares is visible after it, and a variable belongs to the inference of its statement
        assertThat(statement.exit()).isSameAs(block);
        assertThat(block.lookupValue("x")).contains(new Scope.VariableBinding(INT_TERM, inference, false));
        assertThat(block.lookupValue("f")).isPresent();
        assertThat(block.lookupType("range")).isPresent();
        assertThat(block.lookupType("row")).contains(INT);
        // a closure's variable belongs to the inference of the closure's statement too
        final Scope closure = statement.enterClosure();
        closure.declareVariable("y", STRING_TERM);
        assertThat(closure.lookupValue("y")).contains(new Scope.VariableBinding(STRING_TERM, inference, false));
    }

    @Test
    void declarePackageHoldsPackageInOutermostScope() {
        final IPackageStatementFragment abc =
                new IPackageStatementFragment(ImmutableList.of("com", "apple", "abc"), ImmutableList.of());
        final Scope root = Scope.root();
        final Scope statement = root.enterStatement(new TypeInference());
        statement.declarePackage(abc);
        // every scope of the program finds the package
        assertThat(root.packageStatement()).isSameAs(abc);
        assertThat(statement.enterBlock().enterFunction(ImmutableList.of(T)).packageStatement()).isSameAs(abc);
        assertThat(Scope.root().packageStatement()).isNull();
        // a program belongs to one package at most
        assertThatThrownBy(() -> root.declarePackage(
                new IPackageStatementFragment(ImmutableList.of("def"), ImmutableList.of())))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void enterStatementInStatementFails() {
        // a statement of a closure joins the inference of the closure's statement
        final Scope closure = Scope.root().enterStatement(new TypeInference()).enterClosure();
        assertThatThrownBy(() -> closure.enterStatement(new TypeInference())).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void exitOutermostScopeFails() {
        assertThatThrownBy(() -> Scope.root().exit()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void declareVariantAddsVariantToOverloadedFunctionOfScope() {
        final Scope scope = Scope.root();
        final Scope.OverloadedFunctionBinding binding = scope.declareOverloadedFunction(OVERLOADED_ID);
        final IFunctionDeclarationFragment intVariant = variant(INT);
        final IFunctionDeclarationFragment stringVariant = variant(STRING);
        scope.declareVariant(intVariant);
        // a call sees the variants declared before it, so it gets a copy of them
        final List<IFunctionFragment> beforeStringVariant = binding.variants();
        scope.declareVariant(stringVariant);
        assertThat(beforeStringVariant).containsExactly(intVariant);
        assertThat(binding.variants()).containsExactly(intVariant, stringVariant);
        assertThat(functions(scope.lookupValue("id"))).singleElement().isSameAs(binding);
        assertThat(functions(scope.enterBlock().lookupFunction("id"))).singleElement().isSameAs(binding);
        // the scope of a statement declares into the scope that encloses it
        final Scope statement = Scope.root().enterStatement(new TypeInference());
        final Scope.OverloadedFunctionBinding statementBinding = statement.declareOverloadedFunction(OVERLOADED_ID);
        statement.declareVariant(intVariant);
        assertThat(statement.overloadedFunction(OVERLOADED_ID)).containsSame(statementBinding);
        assertThat(statement.exit().overloadedFunction(OVERLOADED_ID)).containsSame(statementBinding);
        assertThat(statementBinding.variants()).containsExactly(intVariant);
    }

    @Test
    void declareOverloadedFunctionInBlockFails() {
        // only the top level of a program and a module declare a name once, so only they can declare an overloaded
        // function, and with it its variants
        final Scope root = Scope.root();
        assertThat(root.isTopLevelOrModule()).isTrue();
        assertThat(root.enterStatement(new TypeInference()).isTopLevelOrModule()).isTrue();
        final Scope module = root.enterModule(root.declareModule(new IModuleFragment("scan", ImmutableList.of(), null)));
        assertThat(module.isTopLevelOrModule()).isTrue();
        assertThat(module.enterClosure().isTopLevelOrModule()).isFalse();
        final Scope block = root.enterBlock();
        assertThat(block.isTopLevelOrModule()).isFalse();
        assertThatThrownBy(() -> block.declareOverloadedFunction(OVERLOADED_ID))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(Scope.OVERLOADED_FUNCTION_PLACE);
        assertThat(module.declareOverloadedFunction(OVERLOADED_ID).function()).isEqualTo(OVERLOADED_ID);
    }

    @Test
    void declareVariantOutsideScopeOfOverloadedFunctionFails() {
        final Scope outer = Scope.root();
        outer.declareOverloadedFunction(OVERLOADED_ID);
        // a variant is declared after its overloaded function, in the same scope, and its key is its own
        assertThatThrownBy(() -> outer.enterBlock().declareVariant(variant(INT)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Scope.root().declareVariant(variant(INT)))
                .isInstanceOf(IllegalArgumentException.class);
        outer.declareVariant(variant(INT));
        assertThatThrownBy(() -> outer.declareVariant(variant(INT))).isInstanceOf(IllegalArgumentException.class);
        // a function that is not a variant is no variant
        assertThatThrownBy(() -> outer.declareVariant(function("id", INT)))
                .isInstanceOf(IllegalArgumentException.class);
        // the overloaded function has its name, so no variable or function of the scope can have it
        assertThatThrownBy(() -> outer.declareVariable("id", INT_TERM)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outer.declareFunction(function("id", INT)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lookupSymbolicOperatorInnerDeclarationHidesOuterOne() {
        final Scope outer = Scope.root();
        // an overloaded function can be the function of an operator; only the top level and a module declare one
        final Scope.OverloadedFunctionBinding outerFunction = outer.declareOverloadedFunction(OVERLOADED_ID);
        outer.declareSymbolicOperator(SymbolicOperator.ADD, outerFunction);
        final Scope inner = outer.enterBlock();
        final Scope.FunctionBinding innerFunction = inner.declareFunction(function("plus", INT));
        inner.declareSymbolicOperator(SymbolicOperator.ADD, innerFunction);
        assertThat(inner.lookupSymbolicOperator(SymbolicOperator.ADD)).containsSame(innerFunction);
        assertThat(inner.exit().lookupSymbolicOperator(SymbolicOperator.ADD)).containsSame(outerFunction);
        // symbolic operators have a namespace of their own, and the two operators with the symbol - are different
        assertThat(inner.lookupSymbolicOperator(SymbolicOperator.SUBTRACT)).isEmpty();
        outer.declareSymbolicOperator(SymbolicOperator.NEGATE, outerFunction);
        assertThat(inner.lookupSymbolicOperator(SymbolicOperator.SUBTRACT)).isEmpty();
        assertThat(inner.lookupSymbolicOperator(SymbolicOperator.NEGATE)).containsSame(outerFunction);
        // a scope declares a symbolic operator once at most
        assertThatThrownBy(() -> outer.declareSymbolicOperator(SymbolicOperator.ADD, outerFunction))
                .isInstanceOf(IllegalArgumentException.class);
        // the scope of a statement declares into the scope that encloses it
        final Scope statement = Scope.root().enterStatement(new TypeInference());
        statement.declareSymbolicOperator(SymbolicOperator.LESS, outerFunction);
        assertThat(statement.exit().lookupSymbolicOperator(SymbolicOperator.LESS)).containsSame(outerFunction);
    }

    @Test
    void ofOperatorSymbolAndOperandCountFindsOperator() {
        assertThat(SymbolicOperator.of("-", 1)).contains(SymbolicOperator.NEGATE);
        assertThat(SymbolicOperator.of("-", 2)).contains(SymbolicOperator.SUBTRACT);
        assertThat(SymbolicOperator.of("!", 1)).contains(SymbolicOperator.NOT);
        assertThat(SymbolicOperator.of(">=", 2)).contains(SymbolicOperator.GREATER_OR_EQUAL);
        // there is no prefix +, no binary !, and no operator && yet
        assertThat(SymbolicOperator.of("+", 1)).isEmpty();
        assertThat(SymbolicOperator.of("!", 2)).isEmpty();
        assertThat(SymbolicOperator.of("&&", 2)).isEmpty();
        assertThat(SymbolicOperator.of("-", 3)).isEmpty();
    }

    @Test
    void enterModuleDeclaresIntoTablesOfModule() {
        final Scope root = Scope.root();
        final IModuleFragment scan = new IModuleFragment("scan", ImmutableList.of(), null);
        final Scope.ModuleBinding binding = root.declareModule(scan);
        final ITypeDeclarationFragment rangeOfScan = new ITypeDeclarationFragment("range", ImmutableList.of(), null,
                scan);
        final Scope block = root.enterModule(binding);
        block.declareExternType(rangeOfScan);
        final Scope.FunctionBinding plus = block.declareFunction(function("plus", INT));
        block.declareSymbolicOperator(SymbolicOperator.ADD, plus);
        // in the scope of the module, a member is in scope by its simple name, and the scope has no inference, so
        // that each member is typed on its own
        assertThat(block.lookupType("range")).contains(new IExternType(rangeOfScan, false));
        assertThat(functions(block.lookupFunction("plus"))).singleElement().isSameAs(plus);
        assertThat(block.lookupSymbolicOperator(SymbolicOperator.ADD)).containsSame(plus);
        assertThat(block.inference()).isNull();
        // outside of the module, it is not
        assertThat(block.exit()).isSameAs(root);
        assertThat(root.lookupType("range")).isEmpty();
        assertThat(root.lookupFunction("plus")).isEmpty();
        assertThat(root.lookupSymbolicOperator(SymbolicOperator.ADD)).isEmpty();
        // the tables outlive the scope, so a later scope of the module sees the members, as does a qualified name
        final Scope later = root.enterStatement(new TypeInference()).enterModule(binding);
        assertThat(later.lookupType("range")).contains(new IExternType(rangeOfScan, false));
        assertThat(root.lookupType(ImmutableList.of("scan", "range"))).contains(new IExternType(rangeOfScan, false));
        assertThat(root.lookupModule("scan")).containsSame(binding);
        assertThat(binding.module()).isEqualTo(scan);
    }

    @Test
    void memberFunctionFindsFunctionOfModule() {
        final Scope root = Scope.root();
        final Scope.ModuleBinding binding =
                root.declareModule(new IModuleFragment("scan", ImmutableList.of(), null));
        final Scope block = root.enterModule(binding);
        final Scope.FunctionBinding plus = block.declareFunction(function("plus", INT));
        final Scope.OverloadedFunctionBinding id = block.declareOverloadedFunction(OVERLOADED_ID);
        block.declareExternType(new ITypeDeclarationFragment("range", ImmutableList.of(), null, binding.module()));
        assertThat(functions(binding.memberFunctions("plus"))).singleElement().isSameAs(plus);
        assertThat(functions(binding.memberFunctions("id"))).singleElement().isSameAs(id);
        // a type of the module is not a function
        assertThat(binding.memberFunctions("range")).isEmpty();
        assertThat(binding.memberFunctions("other")).isEmpty();
    }

    @Test
    void importMemberAddsBindingsOfModuleToTopLevel() {
        final Scope root = Scope.root();
        final IModuleFragment scan = new IModuleFragment("scan", ImmutableList.of(), null);
        final Scope.ModuleBinding binding = root.declareModule(scan);
        final Scope block = root.enterModule(binding);
        final ITypeDeclarationFragment rangeOfScan = new ITypeDeclarationFragment("range", ImmutableList.of(), null,
                scan);
        block.declareExternType(rangeOfScan);
        final Scope.FunctionBinding range = block.declareFunction(function("range", INT));
        block.declareSymbolicOperator(SymbolicOperator.ADD, range);
        root.importMember(binding, "range", "interval");
        // the outermost scope holds the bindings of the module by the new name, and the symbolic operator by its
        // symbol
        assertThat(root.lookupType("interval")).contains(new IExternType(rangeOfScan, false));
        assertThat(functions(root.lookupFunction("interval"))).singleElement().isSameAs(range);
        assertThat(root.lookupSymbolicOperator(SymbolicOperator.ADD)).containsSame(range);
        assertThat(root.lookupType("range")).isEmpty();
        // the module must have a member of the name, and the new names must be new at the top level
        assertThatThrownBy(() -> root.importMember(binding, "nothing", "nothing"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> root.importMember(binding, "range", "interval"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> root.importMember(binding, "range", "scan"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void importAllMembersTakesMembersAtImport() {
        final Scope root = Scope.root();
        final Scope.ModuleBinding binding =
                root.declareModule(new IModuleFragment("scan", ImmutableList.of(), null));
        final Scope block = root.enterModule(binding);
        block.declareExternType(new ITypeDeclarationFragment("range", ImmutableList.of(), null, binding.module()));
        final Scope.FunctionBinding count = block.declareFunction(function("count", INT));
        root.importAllMembers(binding);
        block.declareFunction(function("later", INT));
        assertThat(root.lookupType("range")).isPresent();
        assertThat(functions(root.lookupFunction("count"))).singleElement().isSameAs(count);
        // a member that the module gets after the import is not imported
        assertThat(root.lookupFunction("later")).isEmpty();
    }

    @Test
    void importModuleGivesModuleAnotherName() {
        final Scope root = Scope.root();
        root.declarePackage(new IPackageStatementFragment(ImmutableList.of("com", "apple"), ImmutableList.of()));
        final IModuleFragment scan = new IModuleFragment("scan", ImmutableList.of(), root.packageStatement());
        final Scope.ModuleBinding binding = root.declareModule(scan);
        final ITypeDeclarationFragment rangeOfScan = new ITypeDeclarationFragment("range", ImmutableList.of(),
                root.packageStatement(), scan);
        root.enterModule(binding).declareExternType(rangeOfScan);
        // an import by the own name of the module changes nothing
        root.importModule(binding, "scan");
        root.importModule(binding, "s");
        assertThat(root.lookupModule("s")).containsSame(binding);
        assertThat(root.lookupType(ImmutableList.of("s", "range"))).contains(new IExternType(rangeOfScan, false));
        // only the own name names the module after the name of the package
        assertThat(root.lookupType(ImmutableList.of("com", "apple", "s", "range"))).isEmpty();
        assertThat(root.lookupType(ImmutableList.of("com", "apple", "scan", "range")))
                .contains(new IExternType(rangeOfScan, false));
        // the other name is a name of the top level
        assertThatThrownBy(() -> root.importModule(binding, "s")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> root.declareVariable("s", INT_TERM)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> root.declareModule(new IModuleFragment("s", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
        root.declareVariable("t", INT_TERM);
        assertThatThrownBy(() -> root.importModule(binding, "t")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void enterModuleSeesTopLevelBeforeModule() {
        final Scope root = Scope.root();
        root.declareExternType(RANGE);
        final Scope.ModuleBinding binding = root.declareModule(
                new IModuleFragment("scan", ImmutableList.of(), null));
        final Scope block = root.enterModule(binding);
        assertThat(block.lookupType("range")).contains(new IExternType(RANGE, false));
        // a member hides a declaration of the program in the scope of its module
        final ITypeDeclarationFragment rangeOfScan = new ITypeDeclarationFragment("range", ImmutableList.of(), null,
                binding.module());
        block.declareExternType(rangeOfScan);
        assertThat(block.lookupType("range")).contains(new IExternType(rangeOfScan, false));
        assertThat(root.lookupType("range")).contains(new IExternType(RANGE, false));
    }

    @Test
    void declaringModuleIsModuleOfScopeOrOfStatementInIt() {
        final Scope root = Scope.root();
        final IModuleFragment scan = new IModuleFragment("scan", ImmutableList.of(), null);
        final Scope block = root.enterModule(root.declareModule(scan));
        assertThat(root.declaringModule()).isNull();
        assertThat(block.declaringModule()).isEqualTo(scan);
        assertThat(block.enterStatement(new TypeInference()).declaringModule()).isEqualTo(scan);
        // a function that a member defines in its body is not a member
        assertThat(block.enterFunction(ImmutableList.of()).declaringModule()).isNull();
        assertThat(block.enterFunction(ImmutableList.of()).enterStatement(new TypeInference()).declaringModule())
                .isNull();
    }

    @Test
    void isTopLevelHoldsForProgramAndItsStatements() {
        final Scope root = Scope.root();
        assertThat(root.isTopLevel()).isTrue();
        assertThat(root.enterStatement(new TypeInference()).isTopLevel()).isTrue();
        assertThat(root.enterBlock().isTopLevel()).isFalse();
        assertThat(root.enterFunction(ImmutableList.of()).isTopLevel()).isFalse();
        assertThat(root.enterModule(root.declareModule(new IModuleFragment("scan", ImmutableList.of(), null)))
                .isTopLevel()).isFalse();
    }

    @Test
    void lookupTypeQualifiedNameNamesMemberOfModuleOfPackage() {
        final Scope root = Scope.root();
        root.declarePackage(new IPackageStatementFragment(ImmutableList.of("com", "apple"), ImmutableList.of()));
        final IModuleFragment scan = new IModuleFragment("scan", ImmutableList.of(), root.packageStatement());
        final Scope.ModuleBinding binding = root.declareModule(scan);
        final ITypeDeclarationFragment rangeOfScan = new ITypeDeclarationFragment("range", ImmutableList.of(),
                root.packageStatement(), scan);
        root.enterModule(binding).declareExternType(rangeOfScan);
        final IExternType range = new IExternType(rangeOfScan, false);
        // the name of the module, alone or after the name of the package, and then the name of the member
        assertThat(root.lookupType(ImmutableList.of("scan", "range"))).contains(range);
        assertThat(root.lookupType(ImmutableList.of("com", "apple", "scan", "range"))).contains(range);
        assertThat(root.enterFunction(ImmutableList.of(T)).lookupType(ImmutableList.of("scan", "range")))
                .contains(range);
        // a relative name starts with a module, not with a part of the package
        assertThat(root.lookupType(ImmutableList.of("apple", "scan", "range"))).isEmpty();
        assertThat(root.lookupType(ImmutableList.of("com", "scan", "range"))).isEmpty();
        assertThat(root.lookupType(ImmutableList.of("scan", "other"))).isEmpty();
        assertThat(root.lookupType(ImmutableList.of("other", "range"))).isEmpty();
        assertThat(root.lookupType(ImmutableList.of("scan", "range", "x"))).isEmpty();
    }

    @Test
    void lookupTypeModuleHidesPackageOfItsName() {
        final Scope root = Scope.root();
        root.declarePackage(new IPackageStatementFragment(ImmutableList.of("com"), ImmutableList.of()));
        final IModuleFragment com = new IModuleFragment("com", ImmutableList.of(), root.packageStatement());
        final ITypeDeclarationFragment rangeOfCom = new ITypeDeclarationFragment("range", ImmutableList.of(),
                root.packageStatement(), com);
        root.enterModule(root.declareModule(com)).declareExternType(rangeOfCom);
        final IModuleFragment scan = new IModuleFragment("scan", ImmutableList.of(), root.packageStatement());
        root.enterModule(root.declareModule(scan)).declareExternType(
                new ITypeDeclarationFragment("range", ImmutableList.of(), root.packageStatement(), scan));
        // as in Java, the first part is the module com, so the package com cannot name the module scan
        assertThat(root.lookupType(ImmutableList.of("com", "range"))).contains(new IExternType(rangeOfCom, false));
        assertThat(root.lookupType(ImmutableList.of("com", "scan", "range"))).isEmpty();
    }

    @Test
    void declareModuleTwiceFails() {
        final Scope root = Scope.root();
        root.declareModule(new IModuleFragment("scan", ImmutableList.of(), null));
        assertThatThrownBy(() -> root.declareModule(new IModuleFragment("scan", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
        // the outermost scope holds the modules, so a nested scope declares into it
        assertThatThrownBy(() -> root.enterStatement(new TypeInference())
                .declareModule(new IModuleFragment("scan", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void declareAtTopLevelNameOfModuleFails() {
        // at the top level, a module and a type, a function, or a variable cannot have the same name, in either
        // order of declaration
        final Scope root = Scope.root();
        root.declareModule(new IModuleFragment("scan", ImmutableList.of(), null));
        assertThatThrownBy(() -> root.declareExternType(new ITypeDeclarationFragment("scan", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> root.declareTypeAlias(new ITypeAliasFragment("scan", INT)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> root.declareFunction(function("scan", INT)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> root.declareOverloadedFunction(new IOverloadedFunctionFragment("scan",
                ImmutableList.of(T), ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", T)),
                ImmutableList.of()))).isInstanceOf(IllegalArgumentException.class);
        // the scope of a statement of the program declares into the outermost scope
        assertThatThrownBy(() -> root.enterStatement(new TypeInference()).declareVariable("scan", INT_TERM))
                .isInstanceOf(IllegalArgumentException.class);
        root.declareExternType(RANGE);
        root.declareVariable("x", INT_TERM);
        assertThatThrownBy(() -> root.declareModule(new IModuleFragment("range", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> root.declareModule(new IModuleFragment("x", ImmutableList.of(), null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void declareInNestedScopeNameOfModuleSucceeds() {
        final Scope root = Scope.root();
        final IModuleFragment scan = new IModuleFragment("scan", ImmutableList.of(), null);
        final Scope.ModuleBinding binding = root.declareModule(scan);
        // below the top level, a type, a function, or a variable can have the name of a module, and so can a
        // member of a module
        final Scope body = root.enterFunction(ImmutableList.of()).enterBlock();
        body.declareVariable("scan", INT_TERM);
        body.declareExternType(new ITypeDeclarationFragment("scan", ImmutableList.of(), null));
        final ITypeDeclarationFragment scanOfScan = new ITypeDeclarationFragment("scan", ImmutableList.of(), null,
                scan);
        final Scope block = root.enterModule(binding);
        block.declareExternType(scanOfScan);
        block.declareFunction(function("scan", INT));
        assertThat(block.lookupType("scan")).contains(new IExternType(scanOfScan, false));
        assertThat(root.lookupModule("scan")).containsSame(binding);
    }

    /**
     * Returns the declaration of a function with one parameter of the given type, which is its result type too, and
     * which is generic in {@code T} if the type is {@code T}.
     */
    @Nonnull
    private static IFunctionDeclarationFragment function(@Nonnull final String name, @Nonnull final IType type) {
        return new IFunctionDeclarationFragment(name, type.equals(T) ? ImmutableList.of(T) : ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", type)), type);
    }

    /**
     * Returns the variant of {@code overloaded func id<T>(x: T)} for the given type, which is its result type too.
     */
    @Nonnull
    private static IFunctionDeclarationFragment variant(@Nonnull final IType type) {
        return new IFunctionDeclarationFragment("id", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", type)), type, ImmutableList.of(), null,
                new IOverloadedFunctionFragment.Variant(OVERLOADED_ID, ImmutableList.of(type)));
    }

    /**
     * Returns the functions of a binding of the functions of a name, in the order of their declaration.
     */
    @Nonnull
    private static List<Scope.CalleeBinding> functions(@Nonnull final Optional<? extends Scope.Binding> binding) {
        return ((Scope.FunctionsBinding)binding.orElseThrow()).functions();
    }
}
