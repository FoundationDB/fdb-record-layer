/*
 * FrlIrFragmentVisitor.java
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.half.Half;
import com.apple.foundationdb.record.ir.fragments.IAnnotationFragment;
import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.ICheckedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueLoopFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConcatenationFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IWhileFragment;
import com.apple.foundationdb.record.ir.fragments.IControlFlowFragment;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IImportFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaType;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.ISubscriptFragment;
import com.apple.foundationdb.record.ir.fragments.ISwitchFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.INarrowingFragment;
import com.apple.foundationdb.record.ir.fragments.IUnionConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagsConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.ITagType;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.fragments.ITypeAliasFragment;
import com.apple.foundationdb.record.ir.fragments.ITypeDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IVectorType;
import com.apple.foundationdb.record.ir.fragments.IYieldBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.apple.foundationdb.record.ir.fragments.ParserHelpers;
import com.apple.foundationdb.record.ir.generated.FrlIrParser;
import com.apple.foundationdb.record.ir.generated.FrlIrParserBaseVisitor;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.ParseTree;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Builds the fragments of an FRL-IR program from its parse tree: {@link #visitProgram} builds the
 * {@link IProgramFragment} of a program, and the visit methods for types build the {@link IType} that a type denotes.
 *
 * <p>The visitor keeps the {@link Scope} of the construct it is in. A function definition declares its type parameters
 * and its parameters in a scope of their own, a block opens a scope for what its statements declare, and leaving a
 * construct returns to the enclosing scope. A name in a type is a type only if it is a type parameter, an extern type,
 * or a type alias in scope, so a misspelled type is an error. Names are resolved once, here: a reference to a function
 * refers to the definition or declaration that its name stands for where the reference is, an extern type to its
 * declaration, and a type alias is replaced by its type. A visitor holds the scope of one traversal, so each parse uses
 * a new visitor.</p>
 *
 * <p>The visitor types each statement in three steps, see {@code TypeInference} for the details and an example:</p>
 * <ol>
 *     <li>Infer: the visitor examines the statement. It declares the names of the statement in the scope, and it
 *     states the equations of the statement in the {@code TypeInference} of the scope. The result is a builder, not a
 *     fragment, because the types are not known yet.</li>
 *     <li>Solve: the visitor calls {@code solve()} on the inference.</li>
 *     <li>Build: the visitor calls the builder. The builder resolves the terms, and it makes the fragments.</li>
 * </ol>
 * A statement of a program or of a function body gets its own inference, and the visitor builds it immediately. A
 * statement of a closure or a stream block uses the inference of the statement that the closure or the stream block is
 * in. The visitor builds it together with that statement. The statements of the blocks of an if or a for are typed as
 * the statements around the if or the for. The inference of a statement or an expression gives a builder, not a
 * fragment. So separate visitors infer them, with one method for each alternative of the grammar:
 * {@code StatementInferenceVisitor}, {@code ExpressionInferenceVisitor}, {@code PostfixInferenceVisitor}, and
 * {@code ClosureParameterInferenceVisitor}.
 *
 * <p>A symbolic operator, such as {@code +}, is a call of the function that an {@code @infix} or a {@code @prefix}
 * annotation in scope gives it, so the visitor infers it as a call, without labels. A call or a reference of an
 * overloaded function refers to one of its variants, which the inference chooses from the types of the arguments and
 * the context, see {@code TypeInference.choose}. The variants are in the block of the overloaded function. The visitor
 * first declares the function and all of its variants, and then it checks the bodies of the variants, see
 * {@code declareOverloadedBlock}. So each variant can refer to each other variant of the block.</p>
 *
 * <p>A module of the runtime, {@code module scan { … }}, groups declarations and definitions of types and
 * functions. The visitor reads its members in the scope of the module, so each member records the module and is
 * in scope there by its simple name. A declaration has a simple name, so the block holds all members of the module.
 * Outside of the module, a qualified name names a member: a type in a type, {@code scan.range}, and a function in an
 * expression, {@code scan.foo(x)}, see {@code memberName}. An import, {@code import com.apple.scan.foo}, makes members
 * available at the top level by their simple names, see {@code importStatement}. In a library, see
 * {@link FrlIrLibrary}, an import can also name a module of another file, which the library checks first.</p>
 */
@API(API.Status.EXPERIMENTAL)
public class FrlIrFragmentVisitor extends FrlIrParserBaseVisitor<IFragment> {
    /**
     * The probe of the generic body that the checker infers now, or {@code null} if it checks no such body, see
     * {@link Probe}.
     */
    @Nullable
    private Probe probe;
    /**
     * The inferences of the calls that have an inference of their own, see {@link #separateCall}. A variable of the
     * statement around such a call has another inference, and the message for a variable whose type is not known yet
     * names the call.
     */
    @Nonnull
    private final Set<TypeInference> separateCallInferences = Collections.newSetFromMap(new IdentityHashMap<>());
    /**
     * The template instances whose result types the checker infers now, at the calls that need them, see
     * {@link #inferredInstance}. A template instance that needs its own result type is an error.
     */
    @Nonnull
    private final Set<IFunctionIdentityFragment> inferredInstancesInCheck = new HashSet<>();
    /**
     * The current field of each record that an expansion of a record constructor unrolls over, by the name of the
     * record, see {@link ExpressionInferenceVisitor#expandedRecord}: {@code each x} in the expression of the expansion
     * reads it. A closure or a stream block in the expression can read it too. The body of another function is not in
     * the expansion, also if the checker checks it inside the expression, as for a template instance that a call in
     * the expression needs. So {@code instantiate}, {@code definedOnDemand}, and {@code probed} check such a body with
     * no current fields, and they restore the fields afterwards.
     */
    @Nonnull
    private Map<String, PackElement> packElements = new HashMap<>();


    /**
     * The message of the exception if a callee is not a function of the types of the arguments of a call.
     */
    @Nonnull
    private static final String ARGUMENT_MISMATCH = "a call must call a function that is not nullable with "
            + "arguments of the types of its parameters or of subtypes of them";

    /**
     * The message of the exception if the value of {@code #nullable} does not have the type of its context.
     */
    @Nonnull
    private static final String NULLABLE_VALUE = "the value of #nullable must have the type that its context "
            + "requires without the nullability, or a subtype of that type";

    /**
     * The message of the exception if an argument of a call of a declared function does not have the label of its
     * parameter.
     */
    @Nonnull
    private static final String ARGUMENT_LABELS =
            "an argument must have the label of its parameter, and no label if the parameter has none";

    /**
     * The message of the exception if a call of a function value has a label.
     */
    @Nonnull
    private static final String FUNCTION_VALUE_LABELS = "the arguments of a call of a function value have no labels";

    /**
     * The message of the exception if a dot call calls a function whose first parameter has a label: the value before
     * the dot is the first argument, which has no label.
     */
    @Nonnull
    private static final String DOT_CALL_LABEL = "a dot call calls only a function whose first parameter has no "
            + "label, since the value before the dot is the first argument, without a label";

    /**
     * The start of the message of the exception if the labels and the number of the arguments of a call fit no
     * function of its name, see {@link #chooseFunction}. The full names of the functions of the name follow.
     */
    @Nonnull
    private static final String NO_FUNCTION_FITS = "the labels and the number of the arguments fit no function of the "
            + "name of the call: ";

    /**
     * The start of the message of the exception if the labels and the number of the arguments of a call fit more than
     * one function of its name, see {@link #chooseFunction}. The full names of these functions follow.
     */
    @Nonnull
    private static final String AMBIGUOUS_CALL = "the labels and the number of the arguments fit more than one "
            + "function of the name of the call: ";

    /**
     * The start of the message of the exception if a name without labels names a function as a value, but the name has
     * more than one function, see {@link #onlyFunction}. The full names of the functions of the name follow.
     */
    @Nonnull
    private static final String AMBIGUOUS_REFERENCE = "more than one function has the name of the reference, so its "
            + "full name must name one: ";

    /**
     * The start of the message of the exception if a full name, {@code f(x:)}, names no function, see
     * {@link #labeledFunction}. The full name follows, and then the full names of the functions of the name.
     */
    @Nonnull
    private static final String NO_SUCH_FULL_NAME = "no function has the full name ";

    /**
     * The message of the exception if labels without arguments, {@code (x:)}, follow something other than the name of
     * a function, see {@code functionLabels} in the grammar.
     */
    @Nonnull
    private static final String LABELS_PLACE = "only the name of a function takes its labels without arguments, as "
            + "f(x:) does; a dot call and a call of a value have arguments";

    /**
     * The label that means "no label" in a parameter, {@code _} without backticks.
     */
    @Nonnull
    private static final String NO_LABEL = "_";

    /**
     * The form of a floating-point literal that stands for two field accesses by ordinal, as {@code 0.1} in
     * {@code x.0.1}: two whole numbers with a point between them.
     */
    @Nonnull
    private static final Pattern ORDINAL_PAIR = Pattern.compile("[0-9]+\\.[0-9]+");

    /**
     * The message of the exception if a subscript is not of an array that is not nullable.
     */
    @Nonnull
    private static final String SUBSCRIPT_ARRAY = "a subscript needs an array that is not nullable";

    /**
     * The message of the exception if the index of a subscript is not an int.
     */
    @Nonnull
    private static final String SUBSCRIPT_INDEX = "the index of a subscript must be an int that is not nullable";

    /**
     * The message of the exception if a nullable field access is followed by a field access by ordinal that the lexer
     * reads as one literal with it, as in {@code x?.0.1}.
     */
    @Nonnull
    private static final String NULLABLE_ORDINAL_PAIR = "a nullable field access gives a nullable value, so each step "
            + "of a chain has its own ?.: x?.0?.1, not x?.0.1";

    /**
     * The message of the exception if a yield is not a statement of a stream block.
     */
    @Nonnull
    private static final String YIELD_OUTSIDE_STREAM =
            "a yield must be in a stream block, and not in a function or a closure within one";

    /**
     * The message of the exception if a return is not in the body of a function or a closure.
     */
    @Nonnull
    private static final String RETURN_OUTSIDE_BODY =
            "a return must be in a function or a closure, and not in a stream block, which a yield break ends";

    /**
     * The message of the exception if a consume is not a statement of a stream block.
     */
    @Nonnull
    private static final String CONSUME_OUTSIDE_STREAM =
            "a consume must be in a stream block, and not in a function or a closure within one";

    /**
     * The message of the exception if the cases of a consume are not those that a consume can have.
     */
    @Nonnull
    private static final String CONSUME_CASES =
            "a consume has one .value(x) case and one .stopped(reason) case, and at most one .end case besides";

    /**
     * The message of the exception if the initial value of the state of a consume does not have the type that the
     * state states.
     */
    @Nonnull
    private static final String CONSUME_STATE = "the initial value of the state of a consume must be of the type "
            + "stated for the state or of a subtype of it";

    /**
     * The message of the exception if a continue is not in the value case of a consume with a state.
     */
    @Nonnull
    private static final String CONTINUE_PLACE = "a continue with a value must be in the value case of a consume "
            + "with a state, and not in a for loop, a while loop, a function, a closure, or a stream block within it";

    /**
     * The message of a break or a continue without a value outside of a loop.
     */
    private static final String LOOP_CONTROL_PLACE = "a break or a continue without a value must be in a while loop, "
            + "a for loop, or the value case of a consume, and not in a function, a closure, or a stream block within "
            + "it";

    /**
     * The message of a continue without a value in the value case of a consume with a state.
     */
    private static final String CONTINUE_NEEDS_STATE =
            "a continue in the value case of a consume with a state needs a value, the next state";

    /**
     * The message of a closure, a stream block, or a function that uses a var of the body around it.
     */
    private static final String VAR_OF_ENCLOSING_BODY =
            "a closure, a stream block, or a function cannot use a var of the body around it";

    /**
     * The message of a template that uses a variable of the body around it, see {@link IFunctionTemplateFragment}.
     */
    private static final String TAG_OF_UNION = "a tag of a token must be a tag of its union, which is a tagged union";
    private static final String TOKEN_FROM_CONTEXT =
            "a token without type arguments names the tags of a tagged union, whose union comes from its context";
    private static final String TAGGED_TOKEN = "a token with one type argument names tags of a tagged union that is "
            + "not nullable, as #tag<U>(.X)";
    private static final String REGULAR_TOKEN = "a token with two type arguments names a member type or a sub-union "
            + "of a regular union that is not nullable, and no tags, as #tag<U, T>()";
    private static final String UNION_VALUE_MISMATCH =
            "the value of a union value must be of the member type of its tag or of a subtype of it";
    private static final String NARROWING_VALUE = "the value of a narrowing must be of the union of its token";
    private static final String NARROWING_TOKEN = "a narrowing with by needs a tag or a token of a union";
    private static final String NARROWING_UNION_UNKNOWN =
            "a narrowing by a tag or a type needs a value whose union type is known where the narrowing is written";
    private static final String AS_NEEDS_REGULAR_UNION =
            "a narrowing with as names a member type of a regular union; a tagged union takes by and a tag";
    private static final String BY_TAG_NEEDS_TAGGED_UNION =
            "a narrowing by a tag needs a tagged union; a regular union takes as and a member type";
    private static final String NULLABLE_UNION_MEMBER =
            "a member of a union is not nullable; the union states its nullability itself, as in (int | string)?";
    private static final String PACK_NOT_TYPE =
            "a parameter pack is a type only where it is expanded, as in record<repeat each F>";
    private static final String PACK_NOT_BOUND = "each parameter pack must occur in a parameter, or in the key of a "
            + "variant, as the only field of a record, as in record<repeat each F>";
    private static final String PACK_VALUE = "each expands a variable or a parameter whose type is a record";
    private static final String PACK_LOOP_VARIABLES =
            "a pack loop has one variable for each record that it expands, with distinct names";
    private static final String PACK_LOOP_LENGTHS =
            "the records of a pack loop must have the same number of fields";
    private static final String PACK_ARGUMENT =
            "a parameter pack stands for the fields of a record that is not nullable";
    private static final String TEMPLATE_OUTER_VARIABLE = "a generic function with a call that depends on its type "
            + "parameters cannot use a variable of the body around it, only its parameters, functions, and types";
    // a template has an identity, see Scope#isTopLevelOrModule; a variant that is a template is in the block of its
    // overloaded function, which Scope#OVERLOADED_FUNCTION_PLACE restricts in the same way
    private static final String TEMPLATE_PLACE = "only the top level of a program and a module can declare a generic "
            + "function with a call that depends on its type parameters";
    /**
     * The message of the exception if the value of a return is not of the result type of its function or closure.
     */
    private static final String RETURN_VALUE_MISMATCH = "the value of a return must be of the result type of its "
            + "function or closure, or of a subtype of that type";
    /**
     * The message of the exception if an extern function or an extern variant has no result type: the checker cannot
     * infer it without a body. A function that gives no value states {@code -> void}.
     */
    private static final String EXTERN_RESULT_TYPE = "an extern function and an extern variant state their result "
            + "type, and -> void if they give no value";
    /**
     * The message of the exception if a function in a block, also in the body of another function or of a closure,
     * has no result type. Only a function at the top level of a program can leave it out.
     */
    private static final String NESTED_RESULT_TYPE = "a function in a block states its result type, and -> void if it "
            + "gives no value";
    /**
     * The message of the exception if a reference to a template that does not state its result type is not called:
     * the checker infers the result type of each template instance at the call, from its arguments.
     */
    private static final String INFERRED_TEMPLATE_REFERENCE = "a template that does not state its result type, or an "
            + "overloaded function with such a variant, can only be called, because the checker infers the result "
            + "type of a template instance at its call";
    /**
     * The message of the exception if the check of a function or a template instance whose result type the checker
     * infers needs that result type itself, also through other functions.
     */
    private static final String RECURSIVE_RESULT_TYPE = "the result type that the checker infers for a function or a "
            + "template instance cannot depend on itself: one of the functions must state its result type";
    /**
     * The message of the exception if {@code each x} is outside of an expansion of a record constructor.
     */
    private static final String EACH_OUTSIDE_EXPANSION = "each names the current field of a record only in an "
            + "expansion of a record constructor, repeat each … or repeat …";
    /**
     * The message of the exception if the expression of an expansion with {@code repeat} names no record with
     * {@code each}.
     */
    private static final String EXPANSION_NEEDS_EACH = "the expression of repeat names the current field of a record "
            + "with each";
    /**
     * The message of the exception if the records of an expansion have different numbers of fields.
     */
    private static final String EXPANSION_FIELD_COUNTS = "the records of an expansion must have the same number of "
            + "fields";
    /**
     * The message of the exception if a record of an expansion has no known type.
     */
    private static final String EXPANSION_RECORD_TYPE = "the records of an expansion must have known record types";
    /**
     * The message of the exception if {@code repeat each e} without {@code each} in {@code e} does not give a record
     * with known fields that is not nullable.
     */
    private static final String EXPANSION_RECORD = "repeat each without each adds the fields of a record that is not "
            + "nullable, whose fields are known";
    /**
     * The message of the exception if the value of a copy of an expansion that adds the fields of records has a type
     * that is not known yet, so that the checker cannot tell whether it adds fields.
     */
    private static final String EXPANSION_VALUE_TYPE = "the value of repeat each must have a known type, so that the "
            + "checker can tell whether it is a record whose fields it adds";
    /**
     * The message of the exception if a call that has an inference of its own uses a value of the statement around
     * the call whose type is not known yet, see {@code separateCall}.
     */
    private static final String SEPARATE_CALL_VALUE = "a call of a template that does not state its result type can "
            + "use a value of the statement around the call only once its type is known";
    /**
     * The message of the exception if a function that does not state its result type has no return with a value. A
     * function that gives no value states {@code -> void}.
     */
    private static final String INFERRED_RESULT_NEEDS_VALUE = "a function that does not state its result type gives "
            + "a value with return, and a function that gives no value states -> void";
    /**
     * The message of the exception if the values of the returns of a function that does not state its result type
     * have no common type, as an {@code int} and a {@code bigint}.
     */
    private static final String NO_COMMON_RESULT_TYPE = "the values of the returns of a function that does not state "
            + "its result type must have a common type";
    /**
     * The message of the exception if no return of a function that does not state its result type gives a value whose
     * type the checker can infer without a context, as {@code return null}.
     */
    private static final String RESULT_TYPE_NOT_INFERRED = "the checker infers the result type of a function from the "
            + "values of its returns, and no value of a return has a type without a context: the function must state "
            + "its result type";
    /**
     * The message of the exception if the body of a function whose result type is not {@code void} is a single
     * expression. A function gives its value with {@code return}; a closure can give the value of a single expression.
     */
    private static final String VALUE_NEEDS_RETURN = "a function gives its value with return, also if its body is a "
            + "single expression";
    // the message of the exception if template instances are nested deeper than the limit, see
    // FrlIrOptions#maxInstantiationDepth: the limit is between these parts, and the first template instances of the
    // chain follow
    private static final String INSTANTIATION_LIMIT_START = "the template instances are nested more than ";
    private static final String INSTANTIATION_LIMIT_END = " levels deep, and the check of each one needs the next "
            + "one: ";
    // the number of the template instances at the start of the chain that the message names
    private static final int INSTANTIATION_LIMIT_SHOWN = 3;
    private static final String TYPE_ALIAS_PACK = "a type alias cannot have a parameter pack";

    /**
     * The message of a fragment that a probe of a generic body would build, see {@link Probe}.
     */
    private static final String PROBE_BUILDS_NOTHING = "a probe of a generic body builds no fragments";

    /**
     * The message of the exception if the value of a continue does not have the type of the state of its consume.
     */
    @Nonnull
    private static final String CONTINUE_VALUE =
            "the value of a continue must be of the type of the state of its consume or of a subtype of it";

    /**
     * The message of the exception if the value of an if let does not have a nullable type of its own.
     */
    @Nonnull
    private static final String IF_LET_VALUE = "the value of an if let must have a nullable type of its own: a name, "
            + "a call, a field access, an operation, or a nullable conversion of such a type";

    /**
     * The name of the annotation that makes a function the function of a binary symbolic operator, {@code @infix("+")}.
     */
    @Nonnull
    private static final String INFIX_ANNOTATION = "infix";

    /**
     * The name of the annotation that makes a function the function of a prefix symbolic operator,
     * {@code @prefix("-")}.
     */
    @Nonnull
    private static final String PREFIX_ANNOTATION = "prefix";

    /**
     * The message of the exception if an {@code @infix} or a {@code @prefix} annotation names no symbolic operator of
     * its kind, or if its function does not have one parameter for each operand of the operator.
     */
    @Nonnull
    private static final String SYMBOLIC_OPERATOR_ANNOTATION_FORM = "an @infix or @prefix annotation has one argument "
            + "without a label, a binary or a prefix operator, and its function has one parameter for each operand";

    /**
     * The message of the exception if an {@code @infix} or a {@code @prefix} annotation is not on a function that is
     * not a variant.
     */
    @Nonnull
    private static final String SYMBOLIC_OPERATOR_ANNOTATION_PLACE =
            "an @infix or @prefix annotation can only be on a function that is not a variant";

    /**
     * The message of the exception if a symbolic operator has no function in scope.
     */
    @Nonnull
    private static final String NO_SYMBOLIC_OPERATOR_FUNCTION =
            "a symbolic operator needs a function in scope that an @infix or @prefix annotation gives to it";

    /**
     * The message of the exception if a module is not a statement of a program.
     */
    @Nonnull
    private static final String MODULE_PLACE =
            "a module can only be a statement of a program, not of a module, a function, or a block";

    /**
     * The message of the exception if a statement in the block of a module is not a declaration or a definition of
     * a type or a function.
     */
    @Nonnull
    private static final String MODULE_MEMBERS =
            "the members of a module are declarations and definitions of types and functions";

    /**
     * The message of the exception if a declaration has a qualified name, as {@code extern func scan.foo()} has. A
     * member of a module is declared in the block of the module. So the block holds all members of the module, and
     * each member and each template instance of a template of the module can refer to the same members, see
     * {@link #moduleMembers}.
     */
    @Nonnull
    private static final String QUALIFIED_DECLARATION = "a declaration has a simple name; a member of a module is "
            + "declared in the block of the module";

    /**
     * The message of the exception if an expression uses a module as a value, as in {@code let x = scan}.
     */
    @Nonnull
    private static final String MODULE_NOT_VALUE = "a module is not a value; an expression names a function of an "
            + "module by a qualified name, module.function";

    /**
     * The message of the exception if a qualified name in an expression names no function of its module.
     */
    @Nonnull
    private static final String NO_SUCH_MEMBER = "the module of a qualified name has no function of this name";

    /**
     * The message of the exception if a qualified name that starts with the first part of the fully qualified name of
     * a module does not continue with the rest of that name and one of its functions.
     */
    @Nonnull
    private static final String QUALIFIED_NAME = "a qualified name that starts with the first part of the name of a "
            + "package continues with the rest of the name of the package, then names a module that the program "
            + "declares or imports, and one of its functions";

    /**
     * The message of the exception if an import is not a statement of a program.
     */
    @Nonnull
    private static final String IMPORT_PLACE =
            "an import can only be a statement of a program, not of a module, a function, or a block";

    /**
     * The message of the exception if the name of an import does not name a module by its fully qualified name.
     */
    @Nonnull
    private static final String IMPORT_NAME = "an import names a module by its fully qualified name, the name of "
            + "the package and then the name of the module, and then a member of it or *; the module is a module "
            + "that the program declares before the import, or a module of another file of the library";

    /**
     * The message of the exception if an import of every member of a module gives another name.
     */
    @Nonnull
    private static final String IMPORT_RENAME = "an import of every member of a module cannot give other names";

    /**
     * The message of the exception if a comparison is an operand of another comparison without parentheses, as in
     * {@code a < b < c}. The comparisons do not chain, as in Swift.
     */
    @Nonnull
    private static final String COMPARISON_CHAIN =
            "the comparisons do not chain: a comparison is an operand of another comparison only in parentheses";

    /**
     * The message of the exception if type arguments are given to something that takes none, or in another number.
     */
    @Nonnull
    private static final String TYPE_ARGUMENTS =
            "only a generic or an overloaded function takes type arguments, one for each of its type parameters";

    /**
     * The message of the exception if the type arguments of a record constructor do not state one field for each
     * value.
     */
    @Nonnull
    private static final String RECORD_CONSTRUCTOR_VALUES =
            "the type arguments of a record constructor state one field for each of its values";

    /**
     * The message of the exception if a value of a record constructor with type arguments does not have the label
     * that the call rule requires.
     */
    @Nonnull
    private static final String RECORD_CONSTRUCTOR_LABELS = "with type arguments, a value of a record constructor has "
            + "the name of its field as its label, and no label if the field has none";

    /**
     * The message of the exception if a value of a record constructor does not have the type that its type arguments
     * state for its field.
     */
    @Nonnull
    private static final String RECORD_CONSTRUCTOR_VALUE_MISMATCH = "a value of a record constructor must be of the "
            + "type that the type arguments state for its field or of a subtype of it";

    /**
     * The message of the exception if an element of an array constructor does not have the element type of the array.
     */
    @Nonnull
    private static final String ARRAY_ELEMENT_MISMATCH =
            "each element of an array constructor must be of the element type of the array or of a subtype of it";

    @Nonnull
    private Scope scope;

    /**
     * The options of the compiler, whose limits the checks of this visitor use, see {@link FrlIrOptions}.
     */
    @Nonnull
    private final FrlIrOptions options;

    /**
     * The definitions of the functions that references name by their identities, see {@link FunctionDefinitions}: the
     * collection of the library for a file of a library, and a collection of its own for a script or for a program on
     * its own.
     */
    @Nonnull
    private final FunctionDefinitions definitions;

    /**
     * The template instances that references need and that the checker has not checked yet, in the order of the
     * references, see {@link #instanceReference}. The checker checks them after each outermost statement, see
     * {@link #checkNeededInstances}.
     */
    @Nonnull
    private final Deque<NeededInstance> neededInstances = new ArrayDeque<>();

    /**
     * The needed template instance whose body the checker checks, or {@code null} outside such a check. The template
     * instances that the references of its body need are one level deeper.
     */
    @Nullable
    private NeededInstance checkedInstance;

    /**
     * Whether the checker checks the needed template instances, so that the statements of their bodies do not start
     * this check again.
     */
    private boolean checksNeededInstances;

    /**
     * The number of statements with an inference of their own that the checker checks, one inside the other, see
     * {@link #statement}. After an outermost statement, the checker checks the template instances that it needs.
     */
    private int statementDepth;

    /**
     * The functions and the variants of the blocks of modules, whose signatures step 1 of a block declares before the
     * checker checks their bodies, see {@link #module}, by the parse trees of their definitions. The parse trees are
     * not values, so the map compares them by identity.
     */
    @Nonnull
    private final Map<ParserRuleContext, PendingFunction> pendingFunctions = new IdentityHashMap<>();

    /**
     * The same functions and variants, by the declarations of their signatures, which their bindings hold until the
     * checker defines them, see {@link #referenceToFunction}.
     */
    @Nonnull
    private final Map<IFunctionFragment, PendingFunction> pendingBySignature = new HashMap<>();

    /**
     * Creates a visitor for a program on its own, whose imports can name only the modules that the program declares,
     * with the default options, see {@link FrlIrOptions#DEFAULT}.
     */
    public FrlIrFragmentVisitor() {
        this(FrlIrOptions.DEFAULT);
    }

    /**
     * Creates a visitor for a program on its own, whose imports can name only the modules that the program declares.
     *
     * @param options the options of the compiler
     */
    public FrlIrFragmentVisitor(@Nonnull final FrlIrOptions options) {
        this(ImmutableMap.of(), options, new FunctionDefinitions());
    }

    /**
     * Creates a visitor for a file or a script of a library, see {@link FrlIrLibrary}, whose imports can also name the
     * modules of the files that the library checks before it.
     *
     * @param libraryModules the modules of these files, by their fully qualified names
     * @param options the options of the compiler, the options of the library
     * @param definitions the definitions of the functions that references name by their identities: the collection of
     *        the library for a file of the library, and a child of it for a script, see {@link FunctionDefinitions}
     */
    FrlIrFragmentVisitor(@Nonnull final Map<List<String>, Scope.ModuleBinding> libraryModules,
                         @Nonnull final FrlIrOptions options, @Nonnull final FunctionDefinitions definitions) {
        this.scope = prelude(libraryModules);
        this.options = Objects.requireNonNull(options);
        this.definitions = Objects.requireNonNull(definitions);
    }

    //
    // Programs and statements
    //

    @Nonnull
    @Override
    public IProgramFragment visitProgram(@Nonnull final FrlIrParser.ProgramContext ctx) {
        final List<IStatementFragment> statements = statements(ctx.statements(), null).builder().get();
        // each outermost statement has checked the template instances that it needs already, so the list is empty here
        checkNeededInstances();
        return new IProgramFragment(statements, definitions.tableOf(statements));
    }

    /**
     * Returns the modules that the program declares, once {@link #visitProgram} has built it. A library gives them to
     * the files that it checks after this one, whose imports can then name them.
     *
     * @return the modules, by their fully qualified names
     */
    @Nonnull
    ImmutableMap<List<String>, Scope.ModuleBinding> declaredModules() {
        return scope.declaredModules();
    }

    /**
     * Returns the outermost scope, in which FRL-IR declares the types that it provides itself, rather than a program:
     * the alias {@code stopReason} of the enum of the reasons why a stream stops, see
     * {@link IConsumeFragment#STOP_REASON_TYPE}.
     *
     * @param libraryModules the modules of other files that the imports of the program can name
     */
    @Nonnull
    private static Scope prelude(@Nonnull final Map<List<String>, Scope.ModuleBinding> libraryModules) {
        final Scope root = Scope.root(libraryModules);
        root.declareTypeAlias(IConsumeFragment.STOP_REASON_ALIAS);
        return root;
    }

    /**
     * Infers the statements of a program, a block, a closure, or a stream block. As in Swift, a single expression is
     * the value of its statements: if there is exactly one statement and it is an expression, the expected type of the
     * value of the statements is its context, and its type is the type of the value. Other statements have no value.
     */
    @Nonnull
    private PendingStatements statements(@Nonnull final FrlIrParser.StatementsContext ctx,
                                         @Nullable final TypeInference.Term expectedValue) {
        final List<FrlIrParser.StatementContext> statementContexts = ctx.statement();
        if (statementContexts.size() == 1) {
            final PendingStatement only = statement(statementContexts.get(0), expectedValue);
            return new PendingStatements(() -> ImmutableList.of(only.builder().get()), only.valueType());
        }
        final ImmutableList.Builder<Supplier<IStatementFragment>> builders = ImmutableList.builder();
        for (final FrlIrParser.StatementContext statementContext : statementContexts) {
            builders.add(statement(statementContext, null).builder());
        }
        final ImmutableList<Supplier<IStatementFragment>> pending = builders.build();
        return new PendingStatements(() -> pending.stream()
                .map(Supplier::get)
                .collect(ImmutableList.toImmutableList()), null);
    }

    /**
     * Infers a statement. If the current scope has an inference, the statement uses this inference. This is the case
     * in a closure, in a stream block, and in a block of an if or a for that uses the inference of its statement. The
     * builder of the statement then runs when the visitor builds the statement that owns the inference. If the current
     * scope has no inference, the statement gets a new inference in a new statement scope. The visitor then infers,
     * solves, and builds the statement immediately. After an outermost statement, it checks the template instances
     * that the statement needs, see {@link #checkNeededInstances}.
     *
     * <p>Example: in a function body, each statement gets a new inference. In {@code run { let a = 42; h(a) }}, the two
     * statements of the closure use the inference of the statement {@code run { ... }}.</p>
     */
    @Nonnull
    private PendingStatement statement(@Nonnull final FrlIrParser.StatementContext ctx,
                                       @Nullable final TypeInference.Term expectedValue) {
        if (scope.inference() != null) {
            return new StatementInferenceVisitor(expectedValue, false).visit(ctx);
        }
        final TypeInference statementInference = new TypeInference(options.maxVariantSearchNodes());
        statementDepth++;
        final PendingStatement checked;
        try {
            checked = inScope(scope.enterStatement(statementInference), () -> {
                final PendingStatement pending = new StatementInferenceVisitor(expectedValue, true).visit(ctx);
                statementInference.solve();
                final Probe currentProbe = probe;
                if (currentProbe != null) {
                    // a probe of a generic body builds nothing, see Probe
                    currentProbe.record(statementInference);
                    return new PendingStatement(() -> {
                        throw new IllegalStateException(PROBE_BUILDS_NOTHING);
                    }, pending.valueType());
                }
                final IStatementFragment statement = pending.builder().get();
                return new PendingStatement(() -> statement, pending.valueType());
            });
        } finally {
            statementDepth--;
        }
        if (statementDepth == 0) {
            checkNeededInstances();
        }
        return checked;
    }

    /**
     * Builds a function definition. Its parameters are declared in the scope of the function, which its body is nested
     * in. The scope of the function has no inference, so the statements of the body are typed one by one, also inside a
     * closure, and the type parameters of the function stay inside it.
     */
    @Nonnull
    private IFunctionFragment functionDefinition(@Nonnull final FrlIrParser.FunctionDefinitionContext ctx) {
        final PendingFunction pending = pendingFunctions.get(ctx);
        if (pending != null) {
            // a member of the block of a module, whose signature step 1 of the block declared, see module
            return defined(pending);
        }
        final ImmutableList<IAnnotationFragment> annotations = annotations(ctx.annotation());
        final FrlIrParser.TypeContext resultType = ctx.type();
        if (resultType == null) {
            // only a function at the top level of a program can leave out its result type, see inferredResultType
            Preconditions.checkArgument(scope.isTopLevel(), NESTED_RESULT_TYPE);
            return function(ctx.functionSignature(),
                    (typeParameters, parameters) -> inferredResultType(typeParameters, parameters, ctx.block()),
                    signature -> IFunctionTemplateFragment.isInferredResultType(signature.resultType())
                            // the scope of the function encloses the builder, so its exit is the scope of the declaration
                            ? template(signature, annotations, null, scope.exit(),
                                    () -> parameters(ctx.functionSignature().parameter()), null, ctx.block())
                            : definition(signature, ctx.block(), annotations));
        }
        return function(ctx.functionSignature(), resultType, signature -> {
            if (probe != null) {
                // a function in a generic body that is probed: its body is probed too, and nothing is built; the
                // declaration lets the rest of the probe call the function
                probeBody(signature, ctx.block());
                return new IFunctionDeclarationFragment(signature.name(), signature.typeParameters(),
                        signature.parameters(), signature.resultType(), annotations, null, null, signature.module());
            }
            if (!signature.typeParameters().isEmpty()) {
                final Probe result = probe(signature, ctx.block());
                // a body with a pack is checked for each list of fields of the pack, so it is always a template
                if (result.isDependent || hasPack(signature.typeParameters())) {
                    // the scope of the function encloses the builder, so its exit is the scope of the declaration
                    Preconditions.checkArgument(scope.exit().isTopLevelOrModule(), TEMPLATE_PLACE);
                    Preconditions.checkArgument(!result.usesOuterVariable, TEMPLATE_OUTER_VARIABLE);
                    return template(signature, annotations, null, scope.exit(),
                            () -> parameters(ctx.functionSignature().parameter()), resultType, ctx.block());
                }
            }
            return definition(signature, ctx.block(), annotations);
        });
    }

    /**
     * Builds a function definition that is not a template: the visitor checks its body once, with the result type of
     * the signature.
     */
    @Nonnull
    private IFunctionDefinitionFragment definition(@Nonnull final Signature signature,
                                                   @Nonnull final FrlIrParser.BlockContext block,
                                                   @Nonnull final ImmutableList<IAnnotationFragment> annotations) {
        return registered(new IFunctionDefinitionFragment(signature.name(), signature.typeParameters(),
                signature.parameters(), signature.resultType(), functionBody(signature, block), annotations, null,
                signature.module()));
    }

    /**
     * Infers the result type of a function that does not state it, from the values of its returns: a function at the
     * top level of a program, a member of a module, a variant, or a template instance. A probe of the body collects
     * them, see {@link Scope.ReturnValues}, and the visitor then checks the body with the result type, as for a result
     * type that the function states:
     * <ul>
     *     <li>The values with a type of their own decide, see {@link #hasOwnType}: names, calls, field accesses,
     *     operations, and nullable conversions. The result type is their common type, of which each of their types is a
     *     subtype, nullable only where one of them is nullable. So {@code int} and {@code int?} give {@code int?}, and
     *     {@code int} and {@code bigint} have no common type.</li>
     *     <li>A return of {@code null} makes the result type nullable.</li>
     *     <li>The other values, such as literals, constructors, closures, and stream blocks, take the result type as
     *     their context when the visitor checks the body. So with {@code x: bigint}, the returns {@code return x} and
     *     {@code return 0} give {@code bigint}.</li>
     *     <li>If no value has a type of its own, a second probe infers the other values without a context, as in a
     *     {@code let}, and their common type is the result type: {@code return 1} gives {@code int}.</li>
     * </ul>
     * The function must have a return with a value. A generic function whose body has a dependent call, or that has a
     * parameter pack, is a template: the visitor infers the result type of each template instance from its body, at
     * the call that needs the template instance, see {@link #separateCall}. For a template, the method returns
     * {@link IFunctionTemplateFragment#INFERRED_RESULT_TYPE}.
     *
     * @param typeParameters the type parameters of the function, none for a template instance
     * @param parameters the parameters of the function
     * @param block the body of the function
     * @return the result type, or {@link IFunctionTemplateFragment#INFERRED_RESULT_TYPE} for a template
     */
    @Nonnull
    private IType inferredResultType(@Nonnull final ImmutableList<IGenericType> typeParameters,
                                     @Nonnull final ImmutableList<IFunctionDefinitionFragment.Parameter> parameters,
                                     @Nonnull final FrlIrParser.BlockContext block) {
        final Scope.ReturnValues values = new Scope.ReturnValues(false);
        final Probe result = probe(parameters, new Scope.ReturnTarget(values), block);
        // a body with a pack is checked for each list of fields of the pack, so it is always a template
        if (result.isDependent || hasPack(typeParameters)) {
            Preconditions.checkArgument(!result.usesOuterVariable, TEMPLATE_OUTER_VARIABLE);
            return IFunctionTemplateFragment.INFERRED_RESULT_TYPE;
        }
        if (!values.returnsValue()) {
            final List<FrlIrParser.StatementContext> statements = block.statements().statement();
            throw new IllegalArgumentException(statements.size() == 1
                    && statements.get(0) instanceof FrlIrParser.ExpressionStatementContext
                    ? VALUE_NEEDS_RETURN : INFERRED_RESULT_NEEDS_VALUE);
        }
        List<TypeInference.Term> types = values.ownTypes();
        if (types.isEmpty() && values.returnsContextValue()) {
            final Scope.ReturnValues contextValues = new Scope.ReturnValues(true);
            probe(parameters, new Scope.ReturnTarget(contextValues), block);
            types = contextValues.contextValueTypes();
        }
        Preconditions.checkArgument(!types.isEmpty(), RESULT_TYPE_NOT_INFERRED);
        // the common type is the least type of which each type is a subtype, as for the elements of an array
        final TypeInference commonType = new TypeInference(options.maxVariantSearchNodes());
        final TypeInference.Term common = commonType.unknown();
        for (final TypeInference.Term type : types) {
            commonType.requireSubtype(TypeInference.known(TypeInference.resolve(type)), common, NO_COMMON_RESULT_TYPE);
        }
        commonType.solve();
        final IType resultType = TypeInference.resolve(common);
        return values.returnsNull() ? resultType.withNullability(true) : resultType;
    }

    /**
     * Keeps a definition that references name by its identity, a member of a module or a variant, in the collection
     * of definitions, see {@link FunctionDefinitions}. A template instance is kept under the identity of the template
     * instance instead, see {@link #checkNeededInstances}.
     *
     * @return the definition
     */
    @Nonnull
    private IFunctionDefinitionFragment registered(@Nonnull final IFunctionDefinitionFragment definition) {
        if (IFunctionIdentityFragment.isNamedByIdentity(definition)) {
            definitions.register(IFunctionIdentityFragment.of(definition), definition);
        }
        return definition;
    }

    /**
     * Probes the body of a generic function: infers its statements without building fragments, see {@link Probe}. The
     * probe runs in a scope nested in the scope of the function, so that a later check of the body can declare the
     * parameters again.
     *
     * @return the probe, which tells whether the function is a template
     */
    @Nonnull
    private Probe probe(@Nonnull final Signature signature, @Nonnull final FrlIrParser.BlockContext block) {
        checkValueHasReturn(signature, block);
        return probe(signature.parameters(), new Scope.ReturnTarget(TypeInference.known(signature.resultType())),
                block);
    }

    /**
     * Probes the body of a function with a target of its returns, as {@link #probe(Signature,
     * FrlIrParser.BlockContext)} does. The target of a function that does not state its result type collects the values
     * of the returns, see {@link #inferredResultType}.
     *
     * @return the probe, which tells whether the function is a template
     */
    @Nonnull
    private Probe probe(@Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                        @Nonnull final Scope.ReturnTarget target, @Nonnull final FrlIrParser.BlockContext block) {
        final Probe started = new Probe(scope);
        final Probe enclosing = probe;
        probe = started;
        try {
            inScope(scope.enterBlock(), () -> {
                probeBody(parameters, target, block);
                return null;
            });
        } finally {
            probe = enclosing;
        }
        return started;
    }

    /**
     * Infers the body of a function as {@link #functionBody} does, but builds nothing, for a probe, see {@link Probe}.
     */
    private void probeBody(@Nonnull final Signature signature, @Nonnull final FrlIrParser.BlockContext block) {
        checkValueHasReturn(signature, block);
        probeBody(signature.parameters(), new Scope.ReturnTarget(TypeInference.known(signature.resultType())), block);
    }

    /**
     * Infers the body of a function with a target of its returns, and builds nothing, for a probe, see {@link Probe}.
     */
    private void probeBody(@Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                           @Nonnull final Scope.ReturnTarget target, @Nonnull final FrlIrParser.BlockContext block) {
        parameters.forEach(parameter -> scope.declareVariable(parameter.name(), TypeInference.known(parameter.type())));
        inScope(scope.enterBody(target), () -> statements(block.statements(), null));
    }

    /**
     * Returns the instantiator of a template: it checks the body of the template again for a list of concrete type
     * arguments, in the scope in which the template is declared, see {@link IFunctionTemplateFragment}. A body checked
     * for concrete types has no dependent call, so the check builds an ordinary function definition without type
     * parameters. The checker asks for each template instance once, see {@link #checkNeededInstances}, so the
     * instantiator keeps no template instances.
     *
     * @param signature the signature of the template
     * @param declarationScope the scope in which the template is declared
     * @param build reads the signature and the body again and builds the template instance, in the scope of the
     *        template instance, see {@link #instantiate}
     */
    @Nonnull
    private IFunctionTemplateFragment.Instantiator instantiator(
            @Nonnull final Signature signature, @Nonnull final Scope declarationScope,
            @Nonnull final Function<List<IType>, IFunctionDefinitionFragment> build) {
        return typeArguments -> instantiate(signature, declarationScope, typeArguments, build);
    }

    /**
     * Checks the body of a template for concrete type arguments, see {@link #instantiator}. The check runs after the
     * statement that needs the template instance, see {@link #checkNeededInstances}, so it saves the current scope and
     * probe, and it restores them. In the scope of the template instance, the names of the type parameters are the
     * concrete types.
     */
    @Nonnull
    // the builder reads the scope and the probe that the method sets, which PMD does not see
    @SuppressWarnings("PMD.UnusedAssignment")
    private IFunctionDefinitionFragment instantiate(@Nonnull final Signature signature,
                                                    @Nonnull final Scope declarationScope,
                                                    @Nonnull final List<IType> typeArguments,
                                                    @Nonnull final Function<List<IType>,
                                                            IFunctionDefinitionFragment> build) {
        final Scope caller = scope;
        final Probe callerProbe = probe;
        final Map<String, PackElement> callerElements = packElements;
        scope = declarationScope.enterInstance(signature.typeParameters(), typeArguments);
        probe = null;
        packElements = new HashMap<>();
        try {
            return build.apply(typeArguments);
        } catch (final InstantiationLimitException e) {
            // the message names the chain of template instances already
            throw e;
        } catch (final IllegalArgumentException e) {
            throw new IllegalArgumentException(e.getMessage() + instanceSuffix(signature.fullName(), typeArguments),
                    e);
        } finally {
            scope = caller;
            probe = callerProbe;
            packElements = callerElements;
        }
    }

    /**
     * Returns the part of the message of an exception that names the template instance in whose check the exception
     * happened, as in {@code (in the template instance of same(_:_:) for double)}.
     *
     * @param fullName the full name of the template, see {@link IFunctionFragment#fullName(String, List)}
     */
    @Nonnull
    private static String instanceSuffix(@Nonnull final String fullName, @Nonnull final List<IType> typeArguments) {
        return " (in the template instance of " + instanceName(fullName, typeArguments) + ")";
    }

    /**
     * Returns the name of a template instance in a message: the full name of the template and the type arguments of
     * the template instance, as in {@code same(_:_:) for double}.
     *
     * @param fullName the full name of the template, see {@link IFunctionFragment#fullName(String, List)}
     */
    @Nonnull
    private static String instanceName(@Nonnull final String fullName, @Nonnull final List<IType> typeArguments) {
        return fullName + " for " + typeArguments.stream().map(IType::toString).collect(Collectors.joining(", "));
    }

    /**
     * Checks the template instances that the references of the outermost statement need, in the order of the
     * references, see {@link #instanceReference}. The check of a template instance can need more template instances,
     * one level deeper: they come after the template instances before them. So the check of a template instance of a
     * template that states its result type does not run inside the check of another one, and a chain of template
     * instances that does not end, such as a template instance for {@code T} that needs the template instance for
     * {@code [T]}, ends at the limit of the nesting, see {@link FrlIrOptions#maxInstantiationDepth()}. A template that
     * does not state its result type gets its template instances at the calls instead, see {@link #inferredInstance}. The checker checks a template instance once: a template instance
     * that the collection of definitions has, also from the library, needs no check. So a reference from the body of a
     * template instance to the template instance itself finds the template instance there after the check.
     *
     * @throws IllegalArgumentException if the body of a template instance does not check, or if the template instances
     *         are nested deeper than the limit
     */
    private void checkNeededInstances() {
        if (checksNeededInstances) {
            return;
        }
        checksNeededInstances = true;
        try {
            while (!neededInstances.isEmpty()) {
                final NeededInstance needed = neededInstances.remove();
                if (definitions.lookup(needed.identity()).isEmpty()) {
                    checkNeededInstance(needed);
                }
            }
        } finally {
            checksNeededInstances = false;
            neededInstances.clear();
        }
    }

    /**
     * Checks one needed template instance, see {@link #checkNeededInstances}, and keeps it in the collection of
     * definitions. A check of the template instance that fails gets the names of the template instances that need it,
     * as a check inside the check of each of them would.
     */
    // the references of the body of the template instance read the needed template instance that the method sets, which
    // PMD does not see
    @SuppressWarnings("PMD.UnusedAssignment")
    private void checkNeededInstance(@Nonnull final NeededInstance needed) {
        final int limit = options.maxInstantiationDepth();
        if (needed.level() > limit) {
            throw new InstantiationLimitException(INSTANTIATION_LIMIT_START + limit + INSTANTIATION_LIMIT_END
                    + startOfChain(needed));
        }
        checkedInstance = needed;
        try {
            definitions.register(needed.identity(), needed.template().instantiate(needed.typeArguments()));
        } catch (final IllegalArgumentException e) {
            if (needed.neededBy() == null) {
                throw e;
            }
            final StringBuilder message = new StringBuilder(e.getMessage());
            for (NeededInstance outer = needed.neededBy(); outer != null; outer = outer.neededBy()) {
                message.append(instanceSuffix(outer.identity().fullName(), outer.typeArguments()));
            }
            throw new IllegalArgumentException(message.toString(), e);
        } finally {
            checkedInstance = null;
        }
    }

    /**
     * Returns the start of the chain of the template instances that end with a needed template instance, for the
     * message of the exception of the limit of the nesting: the first template instances, outermost first.
     */
    @Nonnull
    private static String startOfChain(@Nonnull final NeededInstance deepest) {
        final Deque<String> names = new ArrayDeque<>();
        for (NeededInstance instance = deepest; instance != null; instance = instance.neededBy()) {
            names.push(instanceName(instance.identity().fullName(), instance.typeArguments()));
        }
        final String shown = names.stream().limit(INSTANTIATION_LIMIT_SHOWN).collect(Collectors.joining("; "));
        return names.size() > INSTANTIATION_LIMIT_SHOWN ? shown + "; …" : shown;
    }

    /**
     * Builds a function declaration. The declaration records the package of the program, which, together with its
     * annotations, says what the function is outside FRL-IR.
     */
    @Nonnull
    private IFunctionDeclarationFragment functionDeclaration(
            @Nonnull final FrlIrParser.FunctionDeclarationContext ctx) {
        final ImmutableList<IAnnotationFragment> annotations = annotations(ctx.annotation());
        final FrlIrParser.TypeContext resultType = ctx.type();
        Preconditions.checkArgument(resultType != null, EXTERN_RESULT_TYPE);
        return function(ctx.functionSignature(), resultType, signature ->
                new IFunctionDeclarationFragment(signature.name(), signature.typeParameters(), signature.parameters(),
                        signature.resultType(), annotations, scope.packageStatement(), null, signature.module()));
    }

    /**
     * Builds a function from its signature, what a definition and a declaration have in common. The type parameters
     * are declared in a scope of the function, in which the signature is read and the function is built. The function
     * is declared in the enclosing scope once it is built, so that a reference to it refers to the definition. So
     * outside the block of a module, a body cannot call its own function. A member of the block of a module and a
     * variant can call itself, see {@link PendingFunction}, but lowering rejects the recursion. An {@code @infix} or a
     * {@code @prefix} annotation of the function declares its operator there too.
     *
     * @param resultType the result type that the function states, also {@code -> void}
     * @param builder builds the function, in the scope of the function, from the signature
     */
    @Nonnull
    private <F extends IFunctionFragment> F function(@Nonnull final FrlIrParser.FunctionSignatureContext ctx,
                                                     @Nonnull final FrlIrParser.TypeContext resultType,
                                                     @Nonnull final Function<Signature, F> builder) {
        return function(ctx, (typeParameters, parameters) -> type(resultType), builder);
    }

    /**
     * Builds a function from its signature, as {@link #function(FrlIrParser.FunctionSignatureContext,
     * FrlIrParser.TypeContext, Function)} does, with a result type that the function states or that the visitor infers,
     * see {@link #inferredResultType}. The visitor reads the result type in the scope of the function, after the
     * parameters.
     *
     * @param resultType gives the result type from the type parameters and the parameters of the function
     * @param builder builds the function, in the scope of the function, from the signature
     */
    @Nonnull
    private <F extends IFunctionFragment> F function(@Nonnull final FrlIrParser.FunctionSignatureContext ctx,
                                                     @Nonnull final BiFunction<ImmutableList<IGenericType>,
                                                             ImmutableList<IFunctionDefinitionFragment.Parameter>,
                                                             IType> resultType,
                                                     @Nonnull final Function<Signature, F> builder) {
        final ImmutableList<IGenericType> typeParameters = typeParameters(ctx.typeParameters());
        final String name = declarationName(ctx.declarationName());
        final Scope enclosingScope = scope;
        return inScope(scope.enterFunction(typeParameters), () -> {
            final ImmutableList<IFunctionDefinitionFragment.Parameter> parameters = parameters(ctx.parameter());
            checkPacksAreBound(typeParameters, parameters
                    .stream()
                    .map(IFunctionDefinitionFragment.Parameter::type)
                    .collect(ImmutableList.toImmutableList()));
            final Signature signature = new Signature(name, typeParameters, parameters,
                    resultType.apply(typeParameters, parameters), enclosingScope.declaringModule());
            final F function = builder.apply(signature);
            declareSymbolicOperators(enclosingScope, function.annotations(),
                    enclosingScope.declareFunction(function), function.parameters().size());
            return function;
        });
    }

    /**
     * Infers the body of a function definition, in the scope of the function: the parameters become variables of the
     * body, and the result type is the context of the values of its returns. A function gives its value only with
     * {@code return}, so a single expression of the body is a statement whose value the function discards, which only
     * a {@code void} function can have, see {@link #checkValueHasReturn}.
     */
    @Nonnull
    private IBlockFragment functionBody(@Nonnull final Signature signature,
                                        @Nonnull final FrlIrParser.BlockContext block) {
        checkValueHasReturn(signature, block);
        signature.parameters()
                .forEach(parameter -> scope.declareVariable(parameter.name(), TypeInference.known(parameter.type())));
        final Scope.ReturnTarget target = new Scope.ReturnTarget(TypeInference.known(signature.resultType()));
        final PendingStatements body = inScope(scope.enterBody(target), () -> statements(block.statements(), null));
        return new ICheckedBlockFragment(body.builder().get());
    }

    /**
     * Checks that the body of a function whose result type is not {@code void} is not a single expression: a function
     * gives its value with {@code return}. A closure can give the value of a single expression, see
     * {@code inferClosure}.
     *
     * <p>Example: {@code func f(_ x: int) -> int { x }} fails, and {@code func f(_ x: int) -> int { return x }}
     * checks.</p>
     *
     * @throws IllegalArgumentException if the body is a single expression and the result type is not {@code void}
     */
    private static void checkValueHasReturn(@Nonnull final Signature signature,
                                            @Nonnull final FrlIrParser.BlockContext block) {
        final List<FrlIrParser.StatementContext> statements = block.statements().statement();
        Preconditions.checkArgument(signature.resultType().isVoid() || statements.size() != 1
                || !(statements.get(0) instanceof FrlIrParser.ExpressionStatementContext), VALUE_NEEDS_RETURN);
    }

    /**
     * Builds an overloaded function with its block of variants, a statement at the top level of a program, in both
     * steps of the block, see {@link #declareOverloadedBlock}. The block is complete at its closing brace: each
     * variant can refer to each other variant, and each statement after the block can choose each of them.
     */
    @Nonnull
    private IOverloadedFunctionBlockFragment overloadedFunction(
            @Nonnull final FrlIrParser.OverloadedFunctionDeclarationContext ctx) {
        return declareOverloadedBlock(ctx).defined();
    }

    /**
     * Declares an overloaded function and the variants of its block, in step 1 of the block. The function is declared
     * in the current scope, and its variants with it, see {@link #declareVariant}. Like a function, it reads its
     * parameters in a scope of its type parameters. An {@code @infix} or a {@code @prefix} annotation of it declares
     * its operator, which then calls one of its variants. Step 2 checks the bodies of the variants, see
     * {@link OverloadedBlock#defined}: for a statement at the top level right after step 1, and for a member of a
     * module in step 2 of the block of the module, see {@link #moduleMembers}.
     */
    @Nonnull
    private OverloadedBlock declareOverloadedBlock(
            @Nonnull final FrlIrParser.OverloadedFunctionDeclarationContext ctx) {
        final ImmutableList<IAnnotationFragment> annotations = annotations(ctx.annotation());
        final FrlIrParser.FunctionSignatureContext signature = ctx.functionSignature();
        final ImmutableList<IGenericType> typeParameters = typeParameters(signature.typeParameters());
        Preconditions.checkArgument(!hasPack(typeParameters),
                "an overloaded function cannot have a parameter pack, but a variant of it can");
        final String name = declarationName(signature.declarationName());
        final Scope enclosingScope = scope;
        final IOverloadedFunctionFragment function = inScope(scope.enterFunction(typeParameters), () -> {
            final IOverloadedFunctionFragment declared = new IOverloadedFunctionFragment(name, typeParameters,
                    parameters(signature.parameter()), annotations, enclosingScope.declaringModule());
            declareSymbolicOperators(enclosingScope, annotations,
                    enclosingScope.declareOverloadedFunction(declared), declared.parameters().size());
            return declared;
        });
        final ImmutableList.Builder<Supplier<IFunctionFragment>> variants = ImmutableList.builder();
        for (final FrlIrParser.VariantContext variant : ctx.variant()) {
            variants.add(declareVariant(function, enclosingScope, variant));
        }
        return new OverloadedBlock(function, variants.build());
    }

    /**
     * Declares a variant of the block of an overloaded function, in step 1 of the block: an extern variant is built,
     * and a variant with a body is kept until step 2 checks the body, see {@link PendingFunction}. The scope of the
     * variant declares the type parameters of the variant, and its key and its result type are read there. The
     * parameters of the variant are those of the overloaded function, with the key in place of the type parameters,
     * see {@link IOverloadedFunctionFragment#parametersOfVariant}. The variant is declared in the scope of the
     * overloaded function, so each variant of the block can refer to each other one.
     *
     * @param function the overloaded function
     * @param declaringScope the scope of the overloaded function
     * @return gives the variant in step 2: the extern variant, or the template or the definition of the variant
     */
    @Nonnull
    private Supplier<IFunctionFragment> declareVariant(@Nonnull final IOverloadedFunctionFragment function,
                                                       @Nonnull final Scope declaringScope,
                                                       @Nonnull final FrlIrParser.VariantContext ctx) {
        final List<FrlIrParser.AnnotationContext> annotationContexts;
        final FrlIrParser.TypeParametersContext typeParametersCtx;
        final FrlIrParser.TypeArgumentsContext typeArgumentsCtx;
        final FrlIrParser.TypeContext resultType;
        final FrlIrParser.BlockContext block;
        if (ctx instanceof FrlIrParser.VariantDefinitionContext definition) {
            annotationContexts = definition.annotation();
            typeParametersCtx = definition.typeParameters();
            typeArgumentsCtx = definition.typeArguments();
            resultType = definition.type();
            block = definition.block();
        } else {
            final FrlIrParser.VariantDeclarationContext declaration = (FrlIrParser.VariantDeclarationContext)ctx;
            annotationContexts = declaration.annotation();
            typeParametersCtx = declaration.typeParameters();
            typeArgumentsCtx = declaration.typeArguments();
            resultType = declaration.type();
            block = null;
        }
        final ImmutableList<IAnnotationFragment> annotations = annotations(annotationContexts);
        checkNoSymbolicOperator(annotations);
        final ImmutableList<IGenericType> typeParameters = typeParameters(typeParametersCtx);
        return inDeclaringScope(declaringScope.enterFunction(typeParameters), () -> {
            final IOverloadedFunctionFragment.Variant variant = new IOverloadedFunctionFragment.Variant(function,
                    typeParameters, typeArguments(typeArgumentsCtx));
            checkPacksAreBound(typeParameters, variant.typeArguments());
            // the signature of a variant that does not state its result type has a marker for it, until a call needs
            // the result type or step 2 checks the body, see definedOnDemand
            Preconditions.checkArgument(resultType != null || block != null, EXTERN_RESULT_TYPE);
            final Signature signature = new Signature(function.name(), typeParameters,
                    ImmutableList.copyOf(function.parametersOfVariant(variant.typeArguments())),
                    resultType == null ? IFunctionTemplateFragment.INFERRED_RESULT_TYPE : type(resultType),
                    declaringScope.declaringModule());
            if (block == null) {
                final IFunctionDeclarationFragment declaration = new IFunctionDeclarationFragment(signature.name(),
                        typeParameters, signature.parameters(), signature.resultType(), annotations,
                        scope.packageStatement(), variant, signature.module());
                declaringScope.declareVariant(declaration);
                return () -> declaration;
            }
            // a template instance reads the key again in its scope, where the type parameters are concrete
            final IFunctionDeclarationFragment declared = pending(ctx, signature, variant, annotations,
                    () -> ImmutableList.copyOf(function.parametersOfVariant(typeArguments(typeArgumentsCtx))),
                    resultType, block, declaringScope);
            declaringScope.declareVariant(declared);
            final PendingFunction pending = Objects.requireNonNull(pendingFunctions.get(ctx));
            return () -> defined(pending);
        });
    }

    /**
     * Declares the symbolic operators that the {@code @infix} and {@code @prefix} annotations of a function name. Each
     * operator then calls the function. The kind of the annotation gives the number of operands, so it decides between
     * the two operators with the symbol {@code -}: {@code @infix("-")} is the binary minus, and {@code @prefix("-")} is
     * the prefix minus. The function must have one parameter for each operand.
     *
     * <p>Example: {@code @infix("+") overloaded func add<A, B>(a: A, b: B)} makes {@code x + y} a call
     * {@code add(x, y)}, without labels.</p>
     *
     * @param declaringScope the scope that declares the function
     * @param annotations the annotations of the function
     * @param function the function as the scope declares it
     * @param parameterCount the number of parameters of the function
     */
    private static void declareSymbolicOperators(@Nonnull final Scope declaringScope,
                                                 @Nonnull final List<IAnnotationFragment> annotations,
                                                 @Nonnull final Scope.CalleeBinding function,
                                                 final int parameterCount) {
        for (final IAnnotationFragment annotation : annotations) {
            final int operandCount = operandCount(annotation.name());
            if (operandCount > 0) {
                final List<IAnnotationFragment.Argument> arguments = annotation.arguments();
                Preconditions.checkArgument(arguments.size() == 1 && arguments.get(0).label() == null
                        && parameterCount == operandCount, SYMBOLIC_OPERATOR_ANNOTATION_FORM);
                final SymbolicOperator operator = SymbolicOperator.of(arguments.get(0).value(), operandCount)
                        .orElseThrow(() -> new IllegalArgumentException(SYMBOLIC_OPERATOR_ANNOTATION_FORM));
                declaringScope.declareSymbolicOperator(operator, function);
            }
        }
    }

    /**
     * Returns the number of operands of the symbolic operator that an annotation of the given name names: two for
     * {@code @infix}, one for {@code @prefix}, and none for every other annotation.
     */
    private static int operandCount(@Nonnull final String annotationName) {
        return switch (annotationName) {
            case INFIX_ANNOTATION -> 2;
            case PREFIX_ANNOTATION -> 1;
            default -> 0;
        };
    }

    /**
     * Checks that annotations of something other than a function that is not a variant have no {@code @infix} or
     * {@code @prefix} annotation.
     */
    private static void checkNoSymbolicOperator(@Nonnull final List<IAnnotationFragment> annotations) {
        Preconditions.checkArgument(annotations.stream()
                .noneMatch(annotation -> operandCount(annotation.name()) > 0), SYMBOLIC_OPERATOR_ANNOTATION_PLACE);
    }

    /**
     * Builds a type declaration and declares the extern type in the current scope. Like a function declaration, it
     * records the package of the program.
     */
    @Nonnull
    private ITypeDeclarationFragment typeDeclaration(@Nonnull final FrlIrParser.TypeDeclarationContext ctx) {
        final ImmutableList<IAnnotationFragment> annotations = annotations(ctx.annotation());
        checkNoSymbolicOperator(annotations);
        final ITypeDeclarationFragment declaration = new ITypeDeclarationFragment(
                declarationName(ctx.declarationName()), annotations, scope.packageStatement(), scope.declaringModule());
        scope.declareExternType(declaration);
        return declaration;
    }

    /**
     * Builds a type alias and declares it in the current scope. The type is read before the alias is declared, so it
     * cannot refer to the alias. The type of a generic alias is read in a scope that declares the type parameters of
     * the alias, as the types of a generic function are, so that the type parameters are types there only.
     */
    @Nonnull
    private ITypeAliasFragment typeAlias(@Nonnull final FrlIrParser.TypeAliasContext ctx) {
        final ImmutableList<IGenericType> typeParameters = typeParameters(ctx.typeParameters());
        Preconditions.checkArgument(!hasPack(typeParameters), TYPE_ALIAS_PACK);
        final String name = declarationName(ctx.declarationName());
        final IType type = typeParameters.isEmpty()
                ? type(ctx.type())
                : inScope(scope.enterFunction(typeParameters), () -> type(ctx.type()));
        final ITypeAliasFragment alias = new ITypeAliasFragment(name, typeParameters, type, scope.declaringModule());
        scope.declareTypeAlias(alias);
        return alias;
    }

    /**
     * Returns the name that a declaration or a definition of a type or a function states. The name is a simple name,
     * also at the top level of a program: a member of a module is declared in the block of the module, see
     * {@link #QUALIFIED_DECLARATION}. The grammar accepts a qualified name there, so that the error can say why the
     * name is wrong.
     */
    @Nonnull
    private static String declarationName(@Nonnull final FrlIrParser.DeclarationNameContext ctx) {
        final ImmutableList<String> parts = qualifiedName(ctx.qualifiedName());
        Preconditions.checkArgument(parts.size() == 1, QUALIFIED_DECLARATION);
        return parts.get(0);
    }

    /**
     * Builds a module and declares it in the outermost scope: without a block, the module itself, and with a
     * block, the module with its members. The members are checked in the scope of the module, so each member records
     * the module, and it is in scope by its simple name in each member of the block, see {@link #moduleMembers}.
     */
    @Nonnull
    private IStatementFragment module(@Nonnull final FrlIrParser.ModuleDeclarationContext ctx) {
        Preconditions.checkArgument(scope.isTopLevel(), MODULE_PLACE);
        final ImmutableList<IAnnotationFragment> annotations = annotations(ctx.annotation());
        checkNoSymbolicOperator(annotations);
        final IModuleFragment module =
                new IModuleFragment(name(ctx.identifier()), annotations, scope.packageStatement());
        final Scope.ModuleBinding binding = scope.declareModule(module);
        if (ctx.statements() == null) {
            return module;
        }
        final ImmutableList<IStatementFragment> members =
                inScope(scope.enterModule(binding), () -> moduleMembers(ctx.statements().statement()));
        return new IModuleBlockFragment(module, members);
    }

    /**
     * Checks the members of the block of a module in two steps, so that each member can refer to each other member of
     * the block, also to a member that comes after it:
     * <ol>
     *     <li>Step 1 declares the members: first the extern types and the type aliases, which read their types when a
     *     use first needs them, see {@link Scope.LazyTypeAlias}; then, in the order of the text, the overloaded
     *     functions with their variants, see {@link #declareOverloadedBlock}, the extern functions, and the signatures
     *     of the functions that the block defines, with their symbolic operators, see {@link PendingFunction}.</li>
     *     <li>Step 2 checks the bodies of these functions and variants in the order of the text, see
     *     {@link #defined}. A reference to a generic function probes its body first, if no reference did before, see
     *     {@link #probed}. A reference that needs the result type of a function that does not state it checks the
     *     body first, see {@link #definedOnDemand}, and step 2 then keeps that definition.</li>
     * </ol>
     * The checker checks the template instances that the members need after the block, see
     * {@link #checkNeededInstances}, so they can refer to each member of the module.
     */
    @Nonnull
    private ImmutableList<IStatementFragment> moduleMembers(@Nonnull final List<FrlIrParser.StatementContext> members) {
        members.forEach(member -> Preconditions.checkArgument(isModuleMember(member), MODULE_MEMBERS));
        // the parse trees are not values, so the maps compare them by identity
        final Map<FrlIrParser.StatementContext, IStatementFragment> declared = new IdentityHashMap<>();
        final Map<FrlIrParser.StatementContext, Scope.LazyTypeAlias> aliases = new IdentityHashMap<>();
        final Map<FrlIrParser.StatementContext, OverloadedBlock> blocks = new IdentityHashMap<>();
        for (final FrlIrParser.StatementContext member : members) {
            if (member instanceof FrlIrParser.TypeDeclarationStatementContext type) {
                declared.put(member, typeDeclaration(type.typeDeclaration()));
            } else if (member instanceof FrlIrParser.TypeAliasStatementContext alias) {
                aliases.put(member, lazyTypeAlias(alias.typeAlias()));
            }
        }
        for (final FrlIrParser.StatementContext member : members) {
            if (member instanceof FrlIrParser.OverloadedFunctionStatementContext overloaded) {
                blocks.put(member, declareOverloadedBlock(overloaded.overloadedFunctionDeclaration()));
            } else if (member instanceof FrlIrParser.FunctionDeclarationStatementContext declaration) {
                declared.put(member, functionDeclaration(declaration.functionDeclaration()));
            } else if (member instanceof FrlIrParser.FunctionDefinitionStatementContext definition) {
                declarePendingFunction(definition.functionDefinition());
            }
        }
        final ImmutableList.Builder<IStatementFragment> built = ImmutableList.builder();
        for (final FrlIrParser.StatementContext member : members) {
            final IStatementFragment fragment = declared.get(member);
            final Scope.LazyTypeAlias alias = aliases.get(member);
            final OverloadedBlock block = blocks.get(member);
            if (fragment != null) {
                built.add(fragment);
            } else if (alias != null) {
                built.add(alias.alias());
            } else if (block != null) {
                built.add(block.defined());
            } else {
                // a function that the block defines, see functionDefinition
                built.add(statement(member, null).builder().get());
            }
        }
        return built.build();
    }

    /**
     * Declares the signature of a function that the block of a module defines, in step 1 of the block, see
     * {@link #moduleMembers}: the binding of the function holds a declaration of the signature until step 2 defines
     * the function, see {@link #defined}.
     */
    private void declarePendingFunction(@Nonnull final FrlIrParser.FunctionDefinitionContext ctx) {
        final ImmutableList<IAnnotationFragment> annotations = annotations(ctx.annotation());
        final Scope declaringScope = scope;
        final FrlIrParser.TypeContext resultType = ctx.type();
        // the signature of a member that does not state its result type has a marker for it, until a reference needs
        // the result type or step 2 checks the body, see definedOnDemand
        function(ctx.functionSignature(), (typeParameters, parameters) -> resultType == null
                        ? IFunctionTemplateFragment.INFERRED_RESULT_TYPE
                        : type(resultType),
                signature -> pending(ctx, signature, null, annotations,
                        () -> parameters(ctx.functionSignature().parameter()), resultType, ctx.block(),
                        declaringScope));
    }

    /**
     * Returns the declaration of the signature of a function or a variant that the block of a module defines, and
     * keeps the function until step 2 defines it, see {@link PendingFunction}.
     */
    @Nonnull
    private IFunctionDeclarationFragment pending(@Nonnull final ParserRuleContext ctx,
                                                 @Nonnull final Signature signature,
                                                 @Nullable final IOverloadedFunctionFragment.Variant variant,
                                                 @Nonnull final ImmutableList<IAnnotationFragment> annotations,
                                                 @Nonnull final Supplier<ImmutableList<IFunctionDefinitionFragment
                                                         .Parameter>> parameters,
                                                 @Nullable final FrlIrParser.TypeContext resultType,
                                                 @Nonnull final FrlIrParser.BlockContext block,
                                                 @Nonnull final Scope declaringScope) {
        final IFunctionDeclarationFragment declared = new IFunctionDeclarationFragment(signature.name(),
                signature.typeParameters(), signature.parameters(), signature.resultType(), annotations, null, variant,
                signature.module());
        final PendingFunction pending = new PendingFunction(signature, variant, annotations, parameters,
                resultType, block, declaringScope, declared);
        pendingFunctions.put(ctx, pending);
        pendingBySignature.put(declared, pending);
        return declared;
    }

    /**
     * Declares a type alias of the block of a module in step 1 of the block, see {@link #moduleMembers}: the alias
     * reads its type in the scope of the module when a use first needs it, as {@link #typeAlias} reads it.
     */
    @Nonnull
    // the reader reads the scope that it sets, which PMD does not see
    @SuppressWarnings("PMD.UnusedAssignment")
    private Scope.LazyTypeAlias lazyTypeAlias(@Nonnull final FrlIrParser.TypeAliasContext ctx) {
        final ImmutableList<IGenericType> typeParameters = typeParameters(ctx.typeParameters());
        Preconditions.checkArgument(!hasPack(typeParameters), TYPE_ALIAS_PACK);
        final Scope moduleScope = scope;
        final String name = declarationName(ctx.declarationName());
        final Scope.LazyTypeAlias alias = new Scope.LazyTypeAlias(() -> {
            final Scope caller = scope;
            scope = moduleScope;
            try {
                final IType type = typeParameters.isEmpty()
                        ? type(ctx.type())
                        : inScope(scope.enterFunction(typeParameters), () -> type(ctx.type()));
                return new ITypeAliasFragment(name, typeParameters, type, moduleScope.declaringModule());
            } finally {
                scope = caller;
            }
        });
        scope.declareLazyTypeAlias(name, alias);
        return alias;
    }

    /**
     * Defines a function of the block of a module or a variant of the block of an overloaded function in step 2 of the
     * block, see {@link #moduleMembers} and {@link #declareOverloadedBlock}: the template that its probe finds, or the
     * definition with its checked body. The binding then holds it, see {@link #define}.
     */
    @Nonnull
    private IFunctionFragment defined(@Nonnull final PendingFunction pending) {
        probed(pending, false);
        if (pending.template != null) {
            return pending.template;
        }
        if (pending.definition != null) {
            // a reference needed its result type before step 2, see definedOnDemand
            return pending.definition;
        }
        Preconditions.checkArgument(!pending.isDefining, RECURSIVE_RESULT_TYPE);
        pending.isDefining = true;
        final IFunctionDefinitionFragment definition;
        try {
            definition = inDeclaringScope(pending.declaringScope.enterFunction(pending.signature.typeParameters()),
                    () -> {
                        final Signature signature = pending.resultType == null
                                ? pending.signature.withResultType(inferredResultType(
                                        pending.signature.typeParameters(), pending.signature.parameters(),
                                        pending.block))
                                : pending.signature;
                        // the probe found no template, so the result type is one type for the function
                        Preconditions.checkState(!IFunctionTemplateFragment.isInferredResultType(
                                signature.resultType()), "the probe of the function found no template");
                        return registered(new IFunctionDefinitionFragment(signature.name(),
                                signature.typeParameters(), signature.parameters(), signature.resultType(),
                                functionBody(signature, pending.block), pending.annotations, pending.variant,
                                signature.module()));
                    });
        } finally {
            pending.isDefining = false;
        }
        pending.definition = definition;
        define(pending, definition);
        return definition;
    }

    /**
     * Defines a function of the block of a module or a variant that does not state its result type when a reference
     * needs the result type, before step 2 of the block reaches the function, see {@link #defined}. The check runs
     * inside the check of the reference, so it saves the current scope and probe, and it restores them. A function
     * whose check or probe runs cannot give its result type yet: the reference is part of a cycle of functions that
     * need each other's result types, as {@code isEven} and {@code isOdd} that call each other.
     *
     * @return the definition, or the template that the probe of the function finds
     * @throws IllegalArgumentException if the check or the probe of the function runs, or if the body does not check
     */
    // the check reads the probe that the method sets, which PMD does not see
    @SuppressWarnings("PMD.UnusedAssignment")
    @Nonnull
    private IFunctionFragment definedOnDemand(@Nonnull final PendingFunction pending) {
        Preconditions.checkArgument(!pending.isDefining && pending.probeState != ProbeState.PROBING,
                RECURSIVE_RESULT_TYPE);
        final Scope caller = scope;
        final Probe callerProbe = probe;
        final Map<String, PackElement> callerElements = packElements;
        probe = null;
        packElements = new HashMap<>();
        try {
            return defined(pending);
        } catch (final IllegalArgumentException e) {
            throw new IllegalArgumentException(e.getMessage() + bodySuffix(pending), e);
        } finally {
            scope = caller;
            probe = callerProbe;
            packElements = callerElements;
        }
    }

    /**
     * Returns the part of the message of an exception that names the function or the variant in whose body the
     * exception happened, for a check that a reference starts, as in {@code (in the body of isOdd(_:))} and
     * {@code (in the body of the variant of f(_:) for string)}.
     */
    @Nonnull
    private static String bodySuffix(@Nonnull final PendingFunction pending) {
        final IOverloadedFunctionFragment.Variant variant = pending.variant;
        return variant == null
                ? " (in the body of " + pending.signature.fullName() + ")"
                : " (in the body of the variant of " + instanceName(pending.signature.fullName(),
                        variant.typeArguments()) + ")";
    }

    /**
     * Returns the function that a function of the block of a module or a variant is, for a reference that needs its
     * result type: the template that its probe finds, the definition that a check of its body on demand gives if it
     * does not state its result type, see {@link #definedOnDemand}, or else the function itself.
     */
    @Nonnull
    private IFunctionFragment definedFunction(@Nonnull final IFunctionFragment function) {
        final PendingFunction pending = pendingBySignature.get(function);
        if (pending == null) {
            return function;
        }
        probed(pending, true);
        if (pending.template != null) {
            return pending.template;
        }
        return pending.resultType == null ? definedOnDemand(pending) : function;
    }

    /**
     * Probes the body of a generic function of the block of a module or of a generic variant once, see {@link Probe}:
     * in step 2 of the block, see {@link #defined}, or before, when a reference needs to know whether the function is a
     * template. A
     * template gets its fragment at once, which its binding then holds, see {@link #define}. A probe that a reference
     * starts runs during the check of another member, so the message of an exception names the function.
     *
     * @param byReference whether a reference starts the probe
     */
    // the probe reads the scope and the probe that the method sets, which PMD does not see
    @SuppressWarnings("PMD.UnusedAssignment")
    private void probed(@Nonnull final PendingFunction pending, final boolean byReference) {
        if (pending.probeState != ProbeState.NOT_PROBED || pending.signature.typeParameters().isEmpty()) {
            return;
        }
        pending.probeState = ProbeState.PROBING;
        final Scope caller = scope;
        final Probe callerProbe = probe;
        final Map<String, PackElement> callerElements = packElements;
        scope = pending.declaringScope.enterFunction(pending.signature.typeParameters());
        probe = null;
        packElements = new HashMap<>();
        try {
            // a variant that does not state its result type has no result type that its returns can have, so the probe
            // collects them, see inferredResultType
            final Probe result = pending.resultType == null
                    ? probe(pending.signature.parameters(), new Scope.ReturnTarget(new Scope.ReturnValues(false)),
                            pending.block)
                    : probe(pending.signature, pending.block);
            // a body with a pack is checked for each list of fields of the pack, so it is always a template
            if (result.isDependent || hasPack(pending.signature.typeParameters())) {
                Preconditions.checkArgument(!result.usesOuterVariable, TEMPLATE_OUTER_VARIABLE);
                pending.template = template(pending.signature, pending.annotations, pending.variant,
                        pending.declaringScope, pending.parameters, pending.resultType, pending.block);
                define(pending, pending.template);
            }
        } catch (final IllegalArgumentException e) {
            if (!byReference) {
                throw e;
            }
            throw new IllegalArgumentException(e.getMessage() + bodySuffix(pending), e);
        } finally {
            scope = caller;
            probe = callerProbe;
            packElements = callerElements;
            pending.probeState = ProbeState.PROBED;
        }
    }

    /**
     * Gives the binding of a function of the block of a module or of a variant its definition or its template in place
     * of the declaration of its signature, see {@link PendingFunction}.
     */
    private static void define(@Nonnull final PendingFunction pending, @Nonnull final IFunctionFragment defined) {
        if (pending.variant == null) {
            ((Scope.FunctionBinding)pending.declaringScope.declaredFunction(pending.declared.name(),
                    IFunctionFragment.labels(pending.declared.parameters())).orElseThrow()).define(defined);
        } else {
            pending.declaringScope.overloadedFunction(pending.variant.overloadedFunction()).orElseThrow()
                    .replaceVariant(pending.declared, defined);
        }
    }

    /**
     * Returns whether a reference to a function refers to a template, for a probe, see {@link Probe}. A generic
     * function of the block of a module or a generic variant whose probe has not run gets its probe now, see
     * {@link #probed}. A function
     * whose probe runs counts as a template: its body refers to the function that the probe of the reference probes,
     * so the probe cannot tell yet whether it is one.
     */
    private boolean isTemplate(@Nonnull final IFunctionFragment function) {
        final PendingFunction pending = pendingBySignature.get(function);
        if (pending == null) {
            return function instanceof IFunctionTemplateFragment;
        }
        probed(pending, true);
        return pending.probeState == ProbeState.PROBING || pending.template != null;
    }

    /**
     * Returns a template of a generic function whose body has a dependent call: the fragment has the signature of the
     * function, and its instantiator checks the body for the type arguments of each template instance, see
     * {@link #instantiator}.
     *
     * @param variant the variant part of a template that is a variant, which each template instance gets for its type
     *        arguments
     * @param declaringScope the scope that declares the template, in which the template instances are checked
     * @param parameters reads the parameters of the template in the current scope, which each template instance does
     *        again with its types
     * @param resultType the result type that the template states, or {@code null} if it states none: the instantiator
     *        then infers the result type of each template instance, see {@link #inferredResultType}
     * @param block the body of the template
     */
    @Nonnull
    private IFunctionTemplateFragment template(@Nonnull final Signature signature,
                                               @Nonnull final ImmutableList<IAnnotationFragment> annotations,
                                               @Nullable final IOverloadedFunctionFragment.Variant variant,
                                               @Nonnull final Scope declaringScope,
                                               @Nonnull final Supplier<ImmutableList<IFunctionDefinitionFragment
                                                       .Parameter>> parameters,
                                               @Nullable final FrlIrParser.TypeContext resultType,
                                               @Nonnull final FrlIrParser.BlockContext block) {
        return new IFunctionTemplateFragment(signature.name(), signature.typeParameters(), signature.parameters(),
                signature.resultType(), annotations, variant, signature.module(),
                instantiator(signature, declaringScope, typeArguments -> {
                    final ImmutableList<IFunctionDefinitionFragment.Parameter> instanceParameters = parameters.get();
                    final Signature instance = new Signature(signature.name(), ImmutableList.of(), instanceParameters,
                            resultType == null
                                    ? inferredResultType(ImmutableList.of(), instanceParameters, block)
                                    : type(resultType),
                            signature.module());
                    return new IFunctionDefinitionFragment(instance.name(), ImmutableList.of(), instance.parameters(),
                            instance.resultType(), functionBody(instance, block), annotations,
                            variant == null ? null : variant.instance(typeArguments), instance.module());
                }));
    }

    /**
     * Returns whether a statement can be a member of a module: a declaration or a definition of a type or a
     * function, also of an overloaded function with its variants.
     */
    static boolean isModuleMember(@Nonnull final FrlIrParser.StatementContext ctx) {
        return ctx instanceof FrlIrParser.FunctionDefinitionStatementContext
                || ctx instanceof FrlIrParser.FunctionDeclarationStatementContext
                || ctx instanceof FrlIrParser.OverloadedFunctionStatementContext
                || ctx instanceof FrlIrParser.TypeDeclarationStatementContext
                || ctx instanceof FrlIrParser.TypeAliasStatementContext;
    }

    /**
     * Builds an import and adds what it imports to the outermost scope, see {@code Scope.importMember},
     * {@code Scope.importAllMembers}, and {@code Scope.importModule}. The name of the import is fully qualified: the
     * parts of the name of the package of the module come first, then the name of the module, and then the name of a
     * member, or {@code *}. The module is a module that the program declares before the import, or, in a library, a
     * module of another file, see {@link FrlIrLibrary}. A module of the program is in scope by its own name already,
     * so an import of it without another name changes nothing, while the same import of a module of another file
     * makes the module available by its own name. Each import also makes the module available by its fully qualified
     * name.
     *
     * <p>The name alone does not say whether its last part is a module or a member, so the modules decide: if the
     * whole name is the name of a module, the import names that module, and else the import names a member of the
     * module of the name without its last part. A library does not let a module and a package have the same name, so
     * at most one of the two is a module.</p>
     *
     * <p>Example: in {@code package com.apple}, {@code import com.apple.scan.range as interval} names the members
     * {@code range} of the module {@code scan}, which the outermost scope then holds by the name
     * {@code interval}.</p>
     */
    @Nonnull
    private IImportFragment importStatement(@Nonnull final FrlIrParser.ImportDeclarationContext ctx) {
        Preconditions.checkArgument(scope.isTopLevel(), IMPORT_PLACE);
        final boolean importsAllMembers = ctx.STAR() != null;
        final String alias = ctx.alias == null ? null : name(ctx.alias);
        Preconditions.checkArgument(alias == null || !importsAllMembers, IMPORT_RENAME);
        final ImmutableList<String> name = qualifiedName(ctx.qualifiedName());
        final Optional<Scope.ModuleBinding> named = scope.lookupImportableModule(name);
        // an import of every member names the module, and another import names it or a member of it
        Preconditions.checkArgument(named.isPresent() || !importsAllMembers, IMPORT_NAME);
        final Scope.ModuleBinding module = named.or(() ->
                        scope.lookupImportableModule(name.subList(0, name.size() - 1)))
                .orElseThrow(() -> new IllegalArgumentException(IMPORT_NAME));
        final String member = named.isPresent() ? null : name.get(name.size() - 1);
        if (importsAllMembers) {
            scope.importAllMembers(module);
        } else if (member != null) {
            scope.importMember(module, member, alias == null ? member : alias);
        } else {
            scope.importModule(module, alias == null ? module.module().name() : alias);
        }
        return new IImportFragment(module.module(), member, importsAllMembers, alias);
    }

    /**
     * Builds the package statement of a program and declares the package, which the outermost scope then holds. Only
     * the first statement of a program can name a package, so the package is in effect for everything the program
     * declares.
     */
    @Nonnull
    private IPackageStatementFragment packageStatement(@Nonnull final FrlIrParser.PackageStatementContext ctx) {
        final FrlIrParser.StatementsContext statements = (FrlIrParser.StatementsContext)ctx.getParent();
        Preconditions.checkArgument(statements.getParent() instanceof FrlIrParser.ProgramContext
                        && statements.statement(0).equals(ctx),
                "a package statement can only be the first statement of a program");
        final FrlIrParser.PackageDeclarationContext declaration = ctx.packageDeclaration();
        final ImmutableList<IAnnotationFragment> annotations = annotations(declaration.annotation());
        checkNoSymbolicOperator(annotations);
        final IPackageStatementFragment packageStatement =
                new IPackageStatementFragment(qualifiedName(declaration.qualifiedName()), annotations);
        scope.declarePackage(packageStatement);
        return packageStatement;
    }

    /**
     * Returns the parts of a qualified name, {@code com.apple.abc}, in order.
     */
    @Nonnull
    static ImmutableList<String> qualifiedName(@Nonnull final FrlIrParser.QualifiedNameContext ctx) {
        return ImmutableList.<String>builder()
                .add(name(ctx.identifier()))
                .addAll(ctx.nameAfterDot().stream().map(FrlIrFragmentVisitor::name).iterator())
                .build();
    }

    @Nonnull
    @Override
    public IAnnotationFragment visitAnnotation(@Nonnull final FrlIrParser.AnnotationContext ctx) {
        return new IAnnotationFragment(name(ctx.identifier()), ctx.annotationArgument()
                .stream()
                .map(this::visitAnnotationArgument)
                .collect(ImmutableList.toImmutableList()));
    }

    @Nonnull
    @Override
    public IAnnotationFragment.Argument visitAnnotationArgument(
            @Nonnull final FrlIrParser.AnnotationArgumentContext ctx) {
        return new IAnnotationFragment.Argument(ctx.identifier() == null ? null : name(ctx.identifier()),
                stringValue(ctx.STRING_LITERAL().getText()));
    }

    @Nonnull
    private ImmutableList<IAnnotationFragment> annotations(@Nonnull final List<FrlIrParser.AnnotationContext> ctx) {
        return ctx.stream().map(this::visitAnnotation).collect(ImmutableList.toImmutableList());
    }

    /**
     * Creates a parameter of a function definition or a function declaration. Without a separate label, the label of
     * the parameter is its name. The label {@code _} without backticks means that the parameter has no label.
     */
    @Nonnull
    @Override
    public IFunctionDefinitionFragment.Parameter visitParameter(@Nonnull final FrlIrParser.ParameterContext ctx) {
        final FrlIrParser.IdentifierContext label = ctx.label == null ? ctx.name : ctx.label;
        return new IFunctionDefinitionFragment.Parameter(isNoLabel(label) ? null : name(label), name(ctx.name),
                type(ctx.type()));
    }

    /**
     * Returns whether an identifier is {@code _} without backticks, which means "no label" in the place of a label.
     */
    private static boolean isNoLabel(@Nonnull final FrlIrParser.IdentifierContext ctx) {
        return NO_LABEL.equals(ctx.getText());
    }

    /**
     * Returns the value of an enum type that has the given name, for an enum value, {@code .RED}, or a case of a
     * switch, {@code case .RED:}.
     */
    @Nonnull
    private static IEnumType.Value enumValue(@Nonnull final IEnumType enumType, @Nonnull final String name) {
        return enumType.values()
                .stream()
                .filter(value -> value.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("an enum value must be a value of its enum type"));
    }

    /**
     * Returns the name of a field of a record constructor: the name that its label gives, or none if it has no label.
     * The label {@code _} needs backticks, because Swift reads {@code (_: 1, 2)} as a tuple without labels.
     */
    @Nonnull
    private static Optional<String> fieldName(@Nullable final FrlIrParser.IdentifierContext label) {
        if (label == null) {
            return Optional.empty();
        }
        Preconditions.checkArgument(!isNoLabel(label),
                "the label of a field of a record constructor cannot be _ without backticks");
        return Optional.of(name(label));
    }

    /**
     * Returns the ordinal that the digits of a field access by ordinal denote. A number beyond the range of an int is
     * the ordinal of no field.
     */
    private static int ordinal(@Nonnull final String digits) {
        try {
            return Integer.parseInt(digits);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(TypeInference.NO_SUCH_FIELD, e);
        }
    }

    /**
     * Returns the type parameters of a generic function, a variant, or a type alias, with the parameter packs among
     * them, {@code each F}, see {@code typeParameter} in the grammar.
     */
    @Nonnull
    private ImmutableList<IGenericType> typeParameters(@Nullable final FrlIrParser.TypeParametersContext ctx) {
        return ctx == null
                ? ImmutableList.of()
                : ctx.typeParameter().stream()
                        .map(typeParameter -> new IGenericType(name(typeParameter.identifier()), false,
                                typeParameter.pack != null))
                        .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns whether type parameters contain a parameter pack.
     */
    private static boolean hasPack(@Nonnull final List<IGenericType> typeParameters) {
        return typeParameters.stream().anyMatch(IGenericType::isPack);
    }

    /**
     * Checks that each parameter pack among type parameters has a binding occurrence in the given types: a record of
     * which the expansion of the pack is the only field, {@code record<repeat each F>}, nullable or not, also within
     * another type. A call binds the pack to the fields of the record that its argument gives there.
     *
     * @param typeParameters the type parameters of a function or a variant
     * @param types the types of its parameters, or the key of a variant
     */
    private static void checkPacksAreBound(@Nonnull final List<IGenericType> typeParameters,
                                           @Nonnull final List<IType> types) {
        for (final IGenericType typeParameter : typeParameters) {
            if (typeParameter.isPack()) {
                Preconditions.checkArgument(types.stream().anyMatch(type -> bindsPack(type, typeParameter.name())),
                        PACK_NOT_BOUND);
            }
        }
    }

    /**
     * Returns whether a type contains a record of which the expansion of the given pack is the only field.
     */
    private static boolean bindsPack(@Nonnull final IType type, @Nonnull final String pack) {
        if (IGenericType.packOf(type).filter(pack::equals).isPresent()) {
            return true;
        }
        if (type instanceof IArrayType arrayType) {
            return bindsPack(arrayType.elementType(), pack);
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().anyMatch(field -> bindsPack(field.type(), pack));
        }
        if (type instanceof IStreamType streamType) {
            return bindsPack(streamType.elementType(), pack);
        }
        return false;
    }

    @Nonnull
    private ImmutableList<IFunctionDefinitionFragment.Parameter> parameters(
            @Nonnull final List<FrlIrParser.ParameterContext> ctx) {
        return ctx.stream().map(this::visitParameter).collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the types of type arguments, read in the current scope.
     */
    @Nonnull
    private ImmutableList<IType> typeArguments(@Nonnull final FrlIrParser.TypeArgumentsContext ctx) {
        return ctx.type().stream().map(this::type).collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the types of type arguments that may be absent.
     *
     * @return the types, or {@code null} if there are no type arguments
     */
    @Nullable
    private ImmutableList<IType> optionalTypeArguments(@Nullable final FrlIrParser.TypeArgumentsContext ctx) {
        return ctx == null ? null : typeArguments(ctx);
    }

    //
    // Expressions
    //

    /**
     * Infers the type of an expression: a primary expression with its postfixes, or an operation, see
     * {@link ExpressionInferenceVisitor}.
     */
    @Nonnull
    private Inferred infer(@Nonnull final FrlIrParser.ExpressionContext ctx,
                           @Nullable final TypeInference.Term expected, @Nonnull final String mismatch) {
        return new ExpressionInferenceVisitor(expected, mismatch).visit(ctx);
    }

    /**
     * Infers the type of the expression in front of the block of an if, a for, or a consume, or in front of the cases
     * of a switch, whose calls take no trailing closure. Its symbolic operators are those of an expression.
     */
    @Nonnull
    private Inferred infer(@Nonnull final FrlIrParser.ConditionExpressionContext ctx,
                           @Nullable final TypeInference.Term expected, @Nonnull final String mismatch) {
        return new ExpressionInferenceVisitor(expected, mismatch).visit(ctx);
    }

    /**
     * Infers an operation, a call of the function that the symbolic operator has in scope, with the operands as the
     * arguments in order and without labels. Type arguments at the operator go to that function, as at a reference to
     * it. Each operand is inferred with the type of its parameter as its context, as an argument of a call is.
     *
     * @param operator the symbolic operator and its type arguments
     * @param operands the operands, expressions or expressions in front of a block
     * @param expected the type that the context of the operation requires, or {@code null} if it requires none
     * @param mismatch the message of the exception if the operation cannot have the expected type
     */
    @Nonnull
    private Inferred operation(@Nonnull final SymbolicOperatorUse operator,
                               @Nonnull final List<ParseTree> operands,
                               @Nullable final TypeInference.Term expected, @Nonnull final String mismatch) {
        final Scope.CalleeBinding function = scope.lookupSymbolicOperator(operator.operator())
                .orElseThrow(() -> new IllegalArgumentException(NO_SYMBOLIC_OPERATOR_FUNCTION));
        final ImmutableList<CallArgument> arguments = operands.stream()
                .map(operand -> new CallArgument(null, false, parameterType ->
                        new ExpressionInferenceVisitor(parameterType, ARGUMENT_MISMATCH).visit(operand)))
                .collect(ImmutableList.toImmutableList());
        final List<IType> typeArguments = optionalTypeArguments(operator.typeArguments());
        if (infersResultAtCall(function)) {
            return separateCall(function, typeArguments, arguments, expected, mismatch);
        }
        return inferCall(reference(function, typeArguments), arguments, expected, mismatch);
    }

    /**
     * Returns whether an expression has a type of its own, which does not come from its context: a name, a call, a
     * field access, an operation, or a nullable conversion. A literal, {@code null}, an enum value, a closure, a stream
     * block, and a record, an array, or a meta constructor take their type from their context, so a nullable context
     * makes them nullable themselves where they can be. Parentheses do not change the expression in them.
     *
     * @param expression an expression or an expression in front of a block
     * @return whether the expression has a type of its own
     */
    private static boolean hasOwnType(@Nonnull final ParseTree expression) {
        final FrlIrParser.PrimaryExpressionContext primary;
        if (expression instanceof FrlIrParser.PostfixExpressionContext postfixExpression) {
            if (!postfixExpression.postfix().isEmpty()) {
                return true;
            }
            primary = postfixExpression.primaryExpression();
        } else if (expression instanceof FrlIrParser.ConditionPostfixExpressionContext conditionPostfixExpression) {
            if (!conditionPostfixExpression.conditionPostfix().isEmpty()) {
                return true;
            }
            primary = conditionPostfixExpression.primaryExpression();
        } else {
            // a prefix or a binary operation, which is a call
            return true;
        }
        if (primary instanceof FrlIrParser.ParenthesizedExpressionContext parenthesized) {
            return hasOwnType(parenthesized.expression());
        }
        return primary instanceof FrlIrParser.NameExpressionContext
                || primary instanceof FrlIrParser.NullableExpressionContext;
    }

    /**
     * Returns the records that the expression of an expansion names with {@code each}, in the order of the text, each
     * once. An expansion in the expression has its own records, so the names in it do not count.
     */
    @Nonnull
    private static List<FrlIrParser.IdentifierContext> packNames(@Nonnull final ParseTree expression) {
        final Map<String, FrlIrParser.IdentifierContext> names = new LinkedHashMap<>();
        collectPackNames(expression, names);
        return ImmutableList.copyOf(names.values());
    }

    private static void collectPackNames(@Nonnull final ParseTree tree,
                                         @Nonnull final Map<String, FrlIrParser.IdentifierContext> names) {
        if (tree instanceof FrlIrParser.PackElementExpressionContext element) {
            names.putIfAbsent(name(element.identifier()), element.identifier());
            return;
        }
        if (tree instanceof FrlIrParser.RecordConstructorFieldContext field
                && (field.spliced != null || field.mapped != null)) {
            return;
        }
        for (int i = 0; i < tree.getChildCount(); i++) {
            collectPackNames(tree.getChild(i), names);
        }
    }

    /**
     * Returns whether an expression is the literal {@code null}, also in parentheses.
     */
    private static boolean isNullLiteral(@Nonnull final FrlIrParser.ExpressionContext expression) {
        if (!(expression instanceof FrlIrParser.PostfixExpressionContext postfixExpression)
                || !postfixExpression.postfix().isEmpty()) {
            return false;
        }
        final FrlIrParser.PrimaryExpressionContext primary = postfixExpression.primaryExpression();
        if (primary instanceof FrlIrParser.ParenthesizedExpressionContext parenthesized) {
            return isNullLiteral(parenthesized.expression());
        }
        return primary instanceof FrlIrParser.LiteralExpressionContext literal
                && literal.literal() instanceof FrlIrParser.NullLiteralContext;
    }

    @Nonnull
    private static SymbolicOperatorUse prefixSymbolicOperator(@Nonnull final FrlIrParser.PrefixOperatorContext ctx) {
        final SymbolicOperator operator =
                ctx.symbol.getType() == FrlIrParser.MINUS ? SymbolicOperator.NEGATE : SymbolicOperator.NOT;
        return new SymbolicOperatorUse(operator, ctx.typeArguments());
    }

    /**
     * Returns the binary symbolic operator of a token. The token type tells the operator, since a token that the lexer
     * folds a line break into has the line break in its text.
     */
    @Nonnull
    private static SymbolicOperator binarySymbolicOperator(@Nonnull final Token symbol) {
        return switch (symbol.getType()) {
            case FrlIrParser.STAR -> SymbolicOperator.MULTIPLY;
            case FrlIrParser.SLASH -> SymbolicOperator.DIVIDE;
            case FrlIrParser.PERCENT -> SymbolicOperator.REMAINDER;
            case FrlIrParser.PLUS -> SymbolicOperator.ADD;
            case FrlIrParser.MINUS -> SymbolicOperator.SUBTRACT;
            case FrlIrParser.LT -> SymbolicOperator.LESS;
            case FrlIrParser.LE -> SymbolicOperator.LESS_OR_EQUAL;
            case FrlIrParser.GT -> SymbolicOperator.GREATER;
            case FrlIrParser.GE -> SymbolicOperator.GREATER_OR_EQUAL;
            case FrlIrParser.EQUAL_EQUAL -> SymbolicOperator.EQUAL;
            case FrlIrParser.BANG_EQUAL -> SymbolicOperator.NOT_EQUAL;
            default -> throw new IllegalStateException("the grammar allows only these binary operators");
        };
    }

    /**
     * Infers the type of an expression, a primary expression followed by postfixes, each of which applies to the
     * expression before it: a call, a trailing closure, a dot call, or a field access. The expected type, if there is
     * one, is the context of the expression: the type stated for a variable, the type of a parameter, or the result
     * type of a body. It is the context of the last postfix, the one whose result the expression is. If the primary
     * expression and the first postfixes are a qualified name of a function of a module, {@code scan.foo(x)}, the
     * postfix that names the function calls it or refers to it, see {@link #memberName}. If the primary expression is
     * a name of functions, a call after it chooses one of them by its labels, see {@link #chooseFunction}, and labels
     * without arguments after it name one of them, {@code f(x:)}, see {@link #labeledFunction}.
     *
     * @param postfixes the postfixes, of the {@code postfix} or the {@code conditionPostfix} rule
     * @param mismatch the message of the exception if the expression cannot have the expected type
     */
    @Nonnull
    private Inferred infer(@Nonnull final FrlIrParser.PrimaryExpressionContext primary,
                           @Nonnull final List<? extends ParseTree> postfixes,
                           @Nullable final TypeInference.Term expected, @Nonnull final String mismatch) {
        if (postfixes.isEmpty()) {
            return new ExpressionInferenceVisitor(expected, mismatch).visit(primary);
        }
        final int last = postfixes.size() - 1;
        final MemberName member = memberName(primary, postfixes);
        // what a postfix applies to has no context of its own: its type follows from the call
        Inferred expression;
        int next;
        final Scope.FunctionsBinding functions = member == null ? functionsOf(primary) : null;
        if (functions != null) {
            final List<IType> typeArguments =
                    optionalTypeArguments(((FrlIrParser.NameExpressionContext)primary).typeArguments());
            final ParseTree first = postfixes.get(0);
            final FrlIrParser.FunctionLabelsContext labels = first instanceof FrlIrParser.CallPostfixContext call
                    ? call.callArguments().functionLabels()
                    : null;
            final List<CallArgument> arguments = labels == null ? callArgumentsOf(first) : null;
            final Scope.CalleeBinding callee = arguments == null ? null : chooseFunction(functions, arguments, false);
            if (callee != null && infersResultAtCall(callee)) {
                // the call has an inference of its own, so the visitor infers it here, see separateCall
                checkLabels(parametersOf(callee), arguments);
                expression = separateCall(callee, typeArguments, arguments, last == 0 ? expected : null, mismatch);
                next = 1;
            } else if (labels == null) {
                expression = reference(callee == null ? onlyFunction(functions) : callee, typeArguments);
                next = 0;
            } else {
                // f(x:) names one function of the name by its full name; as in Swift, it is a function value, whose
                // call has no labels
                final Inferred reference = reference(labeledFunction(functions, labels), typeArguments);
                expression = new Inferred(reference.type(), reference.builder(), null, reference.choice());
                if (last == 0 && expected != null) {
                    inference().requireSubtype(expression.type(), expected, mismatch);
                }
                next = 1;
            }
        } else if (member == null) {
            expression = new ExpressionInferenceVisitor(null, mismatch).visit(primary);
            next = 0;
        } else {
            expression = new MemberInferenceVisitor(member.module(), member.postfix() == last ? expected : null,
                    mismatch).visit(postfixes.get(member.postfix()));
            next = member.postfix() + 1;
        }
        for (int i = next; i <= last; i++) {
            expression = new PostfixInferenceVisitor(expression, i == last ? expected : null, mismatch)
                    .visit(postfixes.get(i));
        }
        return expression;
    }

    /**
     * Returns the functions of the name that a primary expression is, if it is the name of functions in scope, see
     * {@link Scope.FunctionsBinding}.
     *
     * @return the functions of the name, or {@code null} if the primary expression is not the name of functions
     */
    @Nullable
    private Scope.FunctionsBinding functionsOf(@Nonnull final FrlIrParser.PrimaryExpressionContext primary) {
        if (!(primary instanceof FrlIrParser.NameExpressionContext nameExpression)) {
            return null;
        }
        return scope.lookupValue(name(nameExpression.identifier())).orElse(null) instanceof Scope.FunctionsBinding
                functions ? functions : null;
    }

    /**
     * Returns the arguments of a postfix that is a call, of the {@code postfix} or the {@code conditionPostfix} rule.
     *
     * @return the arguments, or {@code null} if the postfix is not a call
     */
    @Nullable
    private List<CallArgument> callArgumentsOf(@Nonnull final ParseTree postfix) {
        if (postfix instanceof FrlIrParser.CallPostfixContext call) {
            return callArguments(call.callArguments());
        }
        if (postfix instanceof FrlIrParser.ConditionCallPostfixContext call) {
            return callArguments(call.arguments());
        }
        return null;
    }

    /**
     * Returns the function of a module that a primary expression and its first postfixes name, if they are a
     * qualified name: {@code scan.foo}, with the name of a module in scope, or {@code com.apple.scan.foo}, with the
     * fully qualified name of a module that the program declares or imports. The parser reads such a name as a name
     * followed by field accesses and dot calls, so the visitor reclassifies the name, as Java does. The first name
     * decides:
     * <ol>
     *     <li>a variable of the name hides the module and the package, so {@code x.foo} accesses a field of
     *     {@code x};</li>
     *     <li>else, a module of the name hides a package of the name, so {@code scan.foo} names the function
     *     {@code foo} of the module {@code scan}; a function of the name hides neither;</li>
     *     <li>else, if the name is the first part of the fully qualified name of a module that the program declares
     *     or imports, the postfixes after it must spell out the rest of the name of a package, then name a module
     *     of that package, and then one of its functions;</li>
     *     <li>else, the expression has no qualified name: its first name is a function, or it is unknown.</li>
     * </ol>
     * Only a name that a field access or a dot call follows can start a qualified name, since a module is not a
     * value. The postfix that names the function calls it, {@code .foo(x)}, which is not a dot call, or refers to it,
     * {@code .foo}.
     *
     * @return the module and the index of the postfix that names its function, or {@code null} if the expression does
     *         not start with a qualified name
     */
    @Nullable
    private MemberName memberName(@Nonnull final FrlIrParser.PrimaryExpressionContext primary,
                                  @Nonnull final List<? extends ParseTree> postfixes) {
        if (!(primary instanceof FrlIrParser.NameExpressionContext nameExpression)
                || nameExpression.typeArguments() != null || postfixName(postfixes.get(0)) == null) {
            return null;
        }
        final String first = name(nameExpression.identifier());
        if (scope.lookupValue(first).orElse(null) instanceof Scope.VariableBinding) {
            return null;
        }
        final Optional<Scope.ModuleBinding> module = scope.lookupModule(first);
        if (module.isPresent()) {
            return new MemberName(module.get(), 0);
        }
        final List<String> name = new ArrayList<>();
        name.add(first);
        if (!scope.startsQualifiedModuleName(name)) {
            return null;
        }
        for (int i = 0; i < postfixes.size(); i++) {
            final ParseTree postfix = postfixes.get(i);
            final String part = postfixName(postfix);
            Preconditions.checkArgument(part != null, QUALIFIED_NAME);
            name.add(part);
            final Optional<Scope.ModuleBinding> named = scope.lookupQualifiedModule(name);
            if (named.isPresent()) {
                Preconditions.checkArgument(isFieldPostfix(postfix) && i + 1 < postfixes.size()
                        && postfixName(postfixes.get(i + 1)) != null, MODULE_NOT_VALUE);
                return new MemberName(named.get(), i + 1);
            }
            // a part of the name of a package is a field access
            Preconditions.checkArgument(isFieldPostfix(postfix) && scope.startsQualifiedModuleName(name),
                    QUALIFIED_NAME);
        }
        throw new IllegalArgumentException(QUALIFIED_NAME);
    }

    /**
     * Returns the name that a field access or a dot call writes after its {@code .}, or {@code null} if the postfix is
     * neither, such as a call or a field access by ordinal.
     */
    @Nullable
    private static String postfixName(@Nonnull final ParseTree postfix) {
        if (postfix instanceof FrlIrParser.FieldPostfixContext field) {
            return name(field.nameAfterDot());
        }
        if (postfix instanceof FrlIrParser.DotCallPostfixContext dotCall) {
            return name(dotCall.nameAfterDot());
        }
        if (postfix instanceof FrlIrParser.ConditionFieldPostfixContext field) {
            return name(field.nameAfterDot());
        }
        if (postfix instanceof FrlIrParser.ConditionDotCallPostfixContext dotCall) {
            return name(dotCall.nameAfterDot());
        }
        return null;
    }

    /**
     * Returns whether a postfix is a field access by name, which is the form of a part of a qualified name before the
     * function.
     */
    private static boolean isFieldPostfix(@Nonnull final ParseTree postfix) {
        return postfix instanceof FrlIrParser.FieldPostfixContext
                || postfix instanceof FrlIrParser.ConditionFieldPostfixContext;
    }

    /**
     * Infers the type of a call. The method makes a new variable for the type of each parameter, one for each
     * argument, and a new variable for the result. It unifies the type of the callee with the function type of these
     * variables, and it requires the result type to be a subtype of the expected type. Then it infers the arguments,
     * each with the variable of its parameter as the expected type. The type of an argument with a type of its own must
     * be a subtype of the type of its parameter, and the other arguments get the type of their parameter. So a closure
     * among the arguments, also a trailing closure, has the type of its parameter as its context before the visitor
     * examines its body.
     *
     * <p>Example: in {@code apply(f: { x in h(x) }, x: 42)} with {@code apply<T, U>(f: (T) -> U, x: T) -> U}, the
     * method makes {@code vP1}, {@code vP2}, and {@code vR}. It unifies {@code ((vT) -> vU, vT) -> vU} with
     * {@code (vP1, vP2) -> vR}. So the closure gets the expected type {@code vP1}, which denotes
     * {@code (vT) -> vU}, and {@code 42} gets {@code vP2}, which denotes the same type as {@code vT}.</p>
     *
     * <p>A call of an overloaded function states the same requirements. Its variant is chosen later, by the types of
     * the arguments and the expected type, see {@code TypeInference.choose}. With written type arguments, the key of
     * the variant is known before the arguments, as in {@code x <<int?, int?> y}. The inference does not choose the
     * variant while the visitor reads the arguments, because a later argument can make the call dependent, see
     * {@code TypeInference.readArguments}.</p>
     *
     * @param arguments the arguments in order, each of which is inferred given the type of its parameter
     */
    @Nonnull
    private Inferred inferCall(@Nonnull final Inferred callee, @Nonnull final List<CallArgument> arguments,
                               @Nullable final TypeInference.Term expected, @Nonnull final String mismatch) {
        final TypeInference inference = inference();
        final ImmutableList<TypeInference.Term> parameterTypes = arguments.stream()
                .map(argument -> inference.unknown())
                .collect(ImmutableList.toImmutableList());
        final TypeInference.Term resultType = inference.unknown();
        inference.unify(callee.type(), inference.function(parameterTypes, resultType), ARGUMENT_MISMATCH);
        if (expected != null) {
            inference.requireSubtype(resultType, expected, mismatch);
        }
        final ImmutableList.Builder<Inferred> inferredArguments = ImmutableList.builder();
        inference.readArguments(callee.choice(), () -> {
            for (int i = 0; i < parameterTypes.size(); i++) {
                inferredArguments.add(arguments.get(i).inference().apply(parameterTypes.get(i)));
            }
        });
        // the arguments can decide the variant of an overloaded function, which the code after the call can need
        inference.propagate();
        final ImmutableList<Inferred> builtArguments = inferredArguments.build();
        return new Inferred(resultType, () -> new IFunctionCallFragment(callee.builder().get(), builtArguments.stream()
                .map(argument -> argument.builder().get())
                .collect(ImmutableList.toImmutableList())));
    }

    /**
     * Checks the labels of the arguments of a call. A call of a declared function writes the label of each parameter
     * before its argument, and no label for a parameter without a label. A trailing closure has no label. A call of a
     * function value has no labels, because a function type has no labels.
     *
     * <p>Example: after {@code extern func range<K>(closed: K, open: K) -> range}, the call
     * {@code range(closed: a, open: b)} is correct. The calls {@code range(a, b)} and {@code range(open: b, closed: a)}
     * fail.</p>
     *
     * @param parameters the parameters of the declared function that the call names, or {@code null} if the callee is
     *        a function value
     * @param arguments the arguments that the call writes, in order
     */
    private static void checkLabels(@Nullable final List<IFunctionDefinitionFragment.Parameter> parameters,
                                    @Nonnull final List<CallArgument> arguments) {
        if (parameters == null) {
            Preconditions.checkArgument(arguments.stream().allMatch(argument -> argument.label() == null),
                    FUNCTION_VALUE_LABELS);
            return;
        }
        if (parameters.size() != arguments.size()) {
            // the unification of the callee with the arguments reports the wrong number of arguments
            return;
        }
        for (int i = 0; i < arguments.size(); i++) {
            final CallArgument argument = arguments.get(i);
            Preconditions.checkArgument(argument.isTrailingClosure()
                            || Objects.equals(argument.label(), parameters.get(i).label().orElse(null)),
                    ARGUMENT_LABELS);
        }
    }

    /**
     * Chooses the function that a call calls among the functions of its name, before inference, as Swift does: by the
     * labels and the number of its arguments, see {@link #fits}. A name of one function needs no choice: the call
     * calls that function, and a wrong label fails in the check of the labels, see {@link #checkLabels}. A dot call
     * calls only a function whose first parameter has no label, see {@link #DOT_CALL_LABEL}.
     *
     * <p>Example: with {@code func f(x: int) -> int} and {@code func f(y: int) -> int}, {@code f(y: 1)} calls the
     * second function, and {@code f(1)} fits neither.</p>
     *
     * @param functions the functions of the name that the call names
     * @param arguments the arguments of the call, without the value before the dot of a dot call
     * @param isDotCall whether the call is a dot call, whose first argument is the value before the dot
     * @return the function
     * @throws IllegalArgumentException if no function or more than one function of the name fits the call
     */
    @Nonnull
    private static Scope.CalleeBinding chooseFunction(@Nonnull final Scope.FunctionsBinding functions,
                                                      @Nonnull final List<CallArgument> arguments,
                                                      final boolean isDotCall) {
        final ImmutableList<Scope.CalleeBinding> candidates = functions.functions();
        if (candidates.size() == 1) {
            final Scope.CalleeBinding function = candidates.get(0);
            Preconditions.checkArgument(!isDotCall || !hasLabeledFirstParameter(function), DOT_CALL_LABEL);
            return function;
        }
        final ImmutableList<Scope.CalleeBinding> fitting = candidates.stream()
                .filter(function -> fits(function.parameters(), arguments, isDotCall, true))
                .collect(ImmutableList.toImmutableList());
        if (fitting.size() == 1) {
            return fitting.get(0);
        }
        if (!fitting.isEmpty()) {
            throw new IllegalArgumentException(AMBIGUOUS_CALL + fullNames(fitting));
        }
        // a function that fits but for the label of its first parameter cannot take the value before a dot
        Preconditions.checkArgument(!isDotCall || candidates.stream()
                .noneMatch(function -> fits(function.parameters(), arguments, true, false)), DOT_CALL_LABEL);
        throw new IllegalArgumentException(NO_FUNCTION_FITS + fullNames(candidates));
    }

    /**
     * Returns whether the parameters of a function fit the arguments of a call by their labels and their number: each
     * argument has the label of its parameter, and no label if the parameter has none. A trailing closure fits the last
     * parameter, whatever its label, if the type of the parameter is a function type or a type parameter, as in Swift.
     * The value before the dot of a dot call is the first argument, which fits a first parameter without a label.
     *
     * @param arguments the arguments of the call, without the value before the dot of a dot call
     * @param isDotCall whether the call is a dot call
     * @param checkFirstLabel whether the first parameter of a dot call must have no label
     */
    private static boolean fits(@Nonnull final List<IFunctionDefinitionFragment.Parameter> parameters,
                                @Nonnull final List<CallArgument> arguments, final boolean isDotCall,
                                final boolean checkFirstLabel) {
        final int offset = isDotCall ? 1 : 0;
        if (parameters.size() != arguments.size() + offset
                || isDotCall && checkFirstLabel && parameters.get(0).label().isPresent()) {
            return false;
        }
        for (int i = 0; i < arguments.size(); i++) {
            final CallArgument argument = arguments.get(i);
            final IFunctionDefinitionFragment.Parameter parameter = parameters.get(i + offset);
            final boolean fitsParameter = argument.isTrailingClosure()
                    ? parameter.type() instanceof IFunctionType || parameter.type() instanceof IGenericType
                    : Objects.equals(argument.label(), parameter.label().orElse(null));
            if (!fitsParameter) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns whether the first parameter of a function has a label, which a dot call cannot give, see
     * {@link #DOT_CALL_LABEL}. A function without parameters has none.
     */
    private static boolean hasLabeledFirstParameter(@Nonnull final Scope.CalleeBinding function) {
        return !function.parameters().isEmpty() && function.parameters().get(0).label().isPresent();
    }

    /**
     * Returns the function that a name without labels names as a value: the only function of the name. As in Swift, a
     * reference to one of several functions of a name needs its full name, {@code f(x:)}, see {@link #labeledFunction}.
     *
     * @param functions the functions of the name
     * @return the function
     * @throws IllegalArgumentException if the name has more than one function
     */
    @Nonnull
    private static Scope.CalleeBinding onlyFunction(@Nonnull final Scope.FunctionsBinding functions) {
        final ImmutableList<Scope.CalleeBinding> candidates = functions.functions();
        if (candidates.size() != 1) {
            throw new IllegalArgumentException(AMBIGUOUS_REFERENCE + fullNames(candidates));
        }
        return candidates.get(0);
    }

    /**
     * Returns the function of a name that a full name names, {@code f(x:)}, see {@code functionLabels} in the grammar:
     * the function whose parameters have these labels. The label {@code _} without backticks stands for a parameter
     * without a label.
     *
     * @param functions the functions of the name
     * @param ctx the labels after the name
     * @return the function
     * @throws IllegalArgumentException if no function of the name has these labels
     */
    @Nonnull
    private static Scope.CalleeBinding labeledFunction(@Nonnull final Scope.FunctionsBinding functions,
                                                       @Nonnull final FrlIrParser.FunctionLabelsContext ctx) {
        final ImmutableList<String> labels = ctx.identifier()
                .stream()
                .map(label -> isNoLabel(label) ? IFunctionFragment.NO_LABEL : IFunctionFragment.writeLabel(name(label)))
                .collect(ImmutableList.toImmutableList());
        return functions.function(labels).orElseThrow(() -> new IllegalArgumentException(NO_SUCH_FULL_NAME
                + IFunctionFragment.fullName(functions.name(), labels) + "; the functions of its name are "
                + fullNames(functions.functions())));
    }

    /**
     * Returns the full names of functions for a message, see {@link IFunctionFragment#fullName(String, List)}.
     */
    @Nonnull
    private static String fullNames(@Nonnull final List<Scope.CalleeBinding> functions) {
        return functions.stream().map(Scope.CalleeBinding::fullName).collect(Collectors.joining(", "));
    }

    /**
     * Returns the arguments of a call: those between the parentheses, if there are parentheses, followed by the
     * trailing closure, if there is one. Each argument is inferred with the type of its parameter as its context, so a
     * trailing closure, like every closure, has that type before its body is inferred.
     */
    @Nonnull
    private ImmutableList<CallArgument> callArguments(@Nonnull final FrlIrParser.CallArgumentsContext ctx) {
        // the labels of a function name, f(x:), follow only a name of functions, see infer
        Preconditions.checkArgument(ctx.functionLabels() == null, LABELS_PLACE);
        final ImmutableList.Builder<CallArgument> arguments = ImmutableList.builder();
        if (ctx.arguments() != null) {
            arguments.addAll(callArguments(ctx.arguments()));
        }
        final FrlIrParser.ClosureContext trailingClosure = ctx.closure();
        if (trailingClosure != null) {
            arguments.add(new CallArgument(null, true, parameterType ->
                    new ExpressionInferenceVisitor(parameterType, ARGUMENT_MISMATCH).inferClosure(trailingClosure)));
        }
        return arguments.build();
    }

    /**
     * Returns the arguments between the parentheses of a call, each with its label, if it has one. Each argument is
     * inferred with the type of its parameter as its context. A call cannot write the label {@code _} without
     * backticks: it writes no label for a parameter without a label.
     */
    @Nonnull
    private ImmutableList<CallArgument> callArguments(@Nonnull final FrlIrParser.ArgumentsContext ctx) {
        return ctx.argument()
                .stream()
                .map(argument -> {
                    Preconditions.checkArgument(argument.label == null || !isNoLabel(argument.label), ARGUMENT_LABELS);
                    return new CallArgument(argument.label == null ? null : name(argument.label), false,
                            parameterType -> infer(argument.expression(), parameterType, ARGUMENT_MISMATCH));
                })
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the type of a reference to a function or an overloaded function, see {@link #functionReference} and
     * {@link #overloadedReference}.
     *
     * @param typeArguments the type arguments that the reference gives, or {@code null} if it gives none
     */
    @Nonnull
    private Inferred reference(@Nonnull final Scope.CalleeBinding function,
                               @Nullable final List<IType> typeArguments) {
        if (function instanceof Scope.OverloadedFunctionBinding overloadedFunction) {
            return overloadedReference(overloadedFunction, typeArguments);
        }
        return functionReference((Scope.FunctionBinding)function, typeArguments);
    }

    /**
     * Returns the type of a reference to a function, in which a new inference variable takes the place of each type
     * parameter of the function; the solutions of the variables become the type arguments of the reference. The
     * reference refers to the function that the name denotes where the reference is. Type arguments that the reference
     * gives, as in {@code id<bigint>}, fix these variables.
     *
     * @param typeArguments the type arguments that the reference gives, or {@code null} if it gives none
     */
    @Nonnull
    private Inferred functionReference(@Nonnull final Scope.FunctionBinding function,
                                       @Nullable final List<IType> typeArguments) {
        defineIfInferred(function);
        Preconditions.checkArgument(!IFunctionTemplateFragment.isInferredResultType(function.function().resultType()),
                INFERRED_TEMPLATE_REFERENCE);
        if (typeArguments != null) {
            // written type arguments fail here, before the inference; inferred ones fail when the fragment is built
            IGenericType.checkNotNullableTwice(function.typeParameters(), typeArguments,
                    ImmutableList.of(function.type()));
        }
        final TypeInference.Instantiation instantiation =
                inference().instantiate(function.typeParameters(), function.type());
        fixTypeArguments(instantiation, typeArguments);
        if (probe != null && isTemplate(function.function())) {
            // a reference to a template in a generic body makes that body a template too, if its type arguments
            // depend on the type parameters of the body, see Probe
            probe.templateReferences.add(instantiation.typeArguments());
        }
        // an instantiated function type resolves to a function type
        return new Inferred(instantiation.type(), () -> {
            final ImmutableList<IType> resolvedArguments = instantiation.typeArguments()
                    .stream()
                    .map(TypeInference::resolve)
                    .collect(ImmutableList.toImmutableList());
            checkPackArguments(function.typeParameters(), resolvedArguments);
            final IFunctionType type = (IFunctionType)TypeInference.resolve(instantiation.type());
            return referenceToFunction(function.function(), resolvedArguments, type);
        }, function.function().parameters());
    }

    /**
     * Returns a reference to a function: to its template instance for a template, see {@link #instanceReference}, and
     * else see {@link #referenceTo}. A function of the block of a module or a variant whose body the checker has not
     * checked yet has the declaration of its signature in place of its fragment, see {@link PendingFunction}: the
     * reference names it by its identity, with that signature, unless the probe of a generic one finds a template.
     *
     * @param typeArguments the types for the type parameters of the function
     * @param type the type of the function for these type arguments
     */
    @Nonnull
    private IFunctionReferenceFragment referenceToFunction(@Nonnull final IFunctionFragment function,
                                                           @Nonnull final List<IType> typeArguments,
                                                           @Nonnull final IFunctionType type) {
        final PendingFunction pending = pendingBySignature.get(function);
        if (pending == null) {
            return function instanceof IFunctionTemplateFragment template
                    ? instanceReference(template, typeArguments, type)
                    : referenceTo(function, typeArguments, type);
        }
        probed(pending, true);
        // a probe builds no reference, so no probe runs here
        Preconditions.checkState(pending.probeState != ProbeState.PROBING, PROBE_BUILDS_NOTHING);
        if (pending.template != null) {
            return instanceReference(pending.template, typeArguments, type);
        }
        final IFunctionIdentityFragment identity = IFunctionIdentityFragment.of(pending.signature.module(),
                function.name(), function.parameters(), function.variant()
                        .map(IOverloadedFunctionFragment.Variant::typeArguments)
                        .orElse(ImmutableList.of()));
        return new IFunctionReferenceFragment(identity, function.typeParameters(), function.parameters(),
                function.resultType(), typeArguments, type);
    }

    /**
     * Returns a reference to a function that is not a template: by its identity if references name the function by
     * its identity, see {@link IFunctionIdentityFragment#isNamedByIdentity}, and by its fragment otherwise.
     *
     * @param typeArguments the types for the type parameters of the function
     * @param type the type of the function for these type arguments
     */
    @Nonnull
    private static IFunctionReferenceFragment referenceTo(@Nonnull final IFunctionFragment function,
                                                          @Nonnull final List<IType> typeArguments,
                                                          @Nonnull final IFunctionType type) {
        if (IFunctionIdentityFragment.isNamedByIdentity(function)) {
            return new IFunctionReferenceFragment(IFunctionIdentityFragment.of(function), function.typeParameters(),
                    function.parameters(), function.resultType(), typeArguments, type);
        }
        return new IFunctionReferenceFragment(function, typeArguments, type);
    }

    /**
     * Returns a reference to the template instance of a template for type arguments, which names the template instance
     * by its identity, see {@link IFunctionIdentityFragment#instance}. The reference needs only the identity and the
     * type, so the checker checks the template instance later, after the outermost statement, see
     * {@link #checkNeededInstances}: the reference adds the template instance to the needed template instances, unless
     * the collection of definitions has it already. The template instance is one level deeper than the template
     * instance whose body has the reference.
     *
     * @param typeArguments one concrete type for each type parameter of the template
     * @param type the type of the reference: the type of the template with the type arguments in place of the type
     *        parameters
     */
    @Nonnull
    private IFunctionReferenceFragment instanceReference(@Nonnull final IFunctionTemplateFragment template,
                                                         @Nonnull final List<IType> typeArguments,
                                                         @Nonnull final IFunctionType type) {
        final IFunctionIdentityFragment identity = IFunctionIdentityFragment.of(template).instance(typeArguments);
        if (definitions.lookup(identity).isEmpty()) {
            final NeededInstance neededBy = checkedInstance;
            neededInstances.add(new NeededInstance(identity, template, ImmutableList.copyOf(typeArguments),
                    neededBy == null ? 1 : neededBy.level() + 1, neededBy));
        }
        return IFunctionReferenceFragment.toInstance(identity, template.parameters(), type);
    }

    /**
     * Returns the type of a reference to an overloaded function. Its type has new inference variables for the type
     * parameters, as for a generic function, and a new variable for the result type. The inference then chooses the
     * variant whose key and result type fit these variables, see {@code TypeInference.choose}, from the variants of the
     * block of the overloaded function. The reference refers to that variant. Type arguments that the reference gives,
     * as in {@code add<int, int>}, fix the variables before the choice.
     *
     * @param typeArguments the type arguments that the reference gives, or {@code null} if it gives none
     */
    @Nonnull
    private Inferred overloadedReference(@Nonnull final Scope.OverloadedFunctionBinding binding,
                                         @Nullable final List<IType> typeArguments) {
        Preconditions.checkArgument(!infersResultAtCall(binding), INFERRED_TEMPLATE_REFERENCE);
        return overloadedCallee(binding, typeArguments);
    }

    /**
     * Returns the reference to an overloaded function, with the choice of its variant, see
     * {@link #overloadedReference}. A call with an inference of its own reads the choice after it solves its
     * inference, see {@link #separateCall}.
     */
    @Nonnull
    private Inferred overloadedCallee(@Nonnull final Scope.OverloadedFunctionBinding binding,
                                      @Nullable final List<IType> typeArguments) {
        final TypeInference inference = inference();
        final IOverloadedFunctionFragment function = binding.function();
        final ImmutableList<IType> parameterTypes = function.parameters()
                .stream()
                .map(IFunctionDefinitionFragment.Parameter::type)
                .collect(ImmutableList.toImmutableList());
        if (typeArguments != null) {
            // no variant has a key that makes a type nullable twice, so such type arguments would select none
            IGenericType.checkNotNullableTwice(function.typeParameters(), typeArguments, parameterTypes);
        }
        final TypeInference.Term resultType = inference.unknown();
        final TypeInference.Instantiation instantiation =
                inference.instantiate(function.typeParameters(), parameterTypes, resultType);
        fixTypeArguments(instantiation, typeArguments);
        final TypeInference.Choice choice =
                inference.choose(instantiation.typeArguments(), resultType, binding.variants());
        return new Inferred(instantiation.type(), () -> {
            final IFunctionFragment variant = choice.chosen();
            if (variant.typeParameters().isEmpty()) {
                return referenceToFunction(variant, ImmutableList.of(), variant.type());
            }
            // a variant with a pattern key: the types that the call binds are the type arguments of the reference
            final ImmutableList<IType> patternArguments = choice.patternArguments()
                    .stream()
                    .map(TypeInference::resolve)
                    .collect(ImmutableList.toImmutableList());
            checkPackArguments(variant.typeParameters(), patternArguments);
            final IFunctionType type = (IFunctionType)TypeInference.resolve(instantiation.type());
            return referenceToFunction(variant, patternArguments, type);
        }, function.parameters(), choice);
    }

    /**
     * Returns whether a call of a function has an inference of its own, see {@link #separateCall}: whether the
     * function is a template that does not state its result type, or an overloaded function with a variant that does
     * not state its result type. A function of the block of a module that does not state its result type, and that
     * is not a template, gets its result type now, see {@link #defineIfInferred}, and its call is an ordinary call. A
     * call in the probe of the function itself has an inference of its own, since the probe decides only after it
     * whether the function is a template.
     */
    private boolean infersResultAtCall(@Nonnull final Scope.CalleeBinding callee) {
        if (callee instanceof Scope.OverloadedFunctionBinding overloaded) {
            return overloaded.infersResultTypes();
        }
        final Scope.FunctionBinding function = (Scope.FunctionBinding)callee;
        final PendingFunction pending = pendingBySignature.get(function.function());
        if (pending != null && pending.resultType == null && pending.probeState == ProbeState.PROBING) {
            return true;
        }
        defineIfInferred(function);
        return IFunctionTemplateFragment.isInferredResultType(function.function().resultType());
    }

    /**
     * Gives a function of the block of a module that does not state its result type its result type, if a reference
     * needs it before step 2 of the block reaches the function: the probe tells whether the function is a template,
     * and the body of a function that is not one is checked now, see {@link #definedOnDemand}. The binding of the
     * function then holds the template or the definition.
     */
    private void defineIfInferred(@Nonnull final Scope.FunctionBinding function) {
        final PendingFunction pending = pendingBySignature.get(function.function());
        if (pending == null || pending.resultType != null) {
            return;
        }
        probed(pending, true);
        if (pending.template == null) {
            definedOnDemand(pending);
        }
    }

    /**
     * Returns the parameters of a function or of an overloaded function, whose labels a call writes.
     */
    @Nonnull
    private static List<IFunctionDefinitionFragment.Parameter> parametersOf(@Nonnull final Scope.CalleeBinding callee) {
        if (callee instanceof Scope.OverloadedFunctionBinding overloaded) {
            return overloaded.function().parameters();
        }
        return ((Scope.FunctionBinding)callee).function().parameters();
    }

    /**
     * Infers a call that has an inference of its own: a call of a template that does not state its result type, or of
     * an overloaded function with such a variant, see {@link IFunctionTemplateFragment#INFERRED_RESULT_TYPE}. The
     * visitor infers the callee and the arguments as if the call were a statement of its own, and it solves that
     * inference at once. So the arguments alone give the type arguments, the default kinds of their literals, and the
     * nullabilities, and the context of the call cannot change them. Then the visitor checks the template instance for
     * these type arguments, at once and inside the check of the call, see {@link #inferredInstance}, and the call has
     * the result type of the template instance. A call of an overloaded function takes the variant whose key fits the
     * arguments: the result type of a variant cannot choose it, since the call has no context. A variable of the
     * statement around the call has another inference, so the call can use it only once its type is known.
     *
     * <p>In a probe of a generic body, a call whose type arguments depend on the type parameters of the body has the
     * dependent type, see {@code TypeInference.DEPENDENT}, and it makes the body a template, as a dependent call of an
     * overloaded function does.</p>
     *
     * <p>Example: in {@code let s = same(1, 2)} with a template {@code func same<T>(_ a: T, _ b: T)} that does not
     * state its result type, the inference of the call gives {@code T = int}. The visitor checks the template instance
     * for {@code int}, whose returns give {@code boolean}, so the call is a {@code boolean}.</p>
     *
     * @param callee the function that the call calls
     * @param typeArguments the type arguments that the call gives, or {@code null} if it gives none
     * @param arguments the arguments of the call, which have the labels of the parameters
     * @param expected the type that the context of the call requires, or {@code null} if it requires none
     * @param mismatch the message of the exception if the call cannot have the expected type
     */
    @Nonnull
    private Inferred separateCall(@Nonnull final Scope.CalleeBinding callee, @Nullable final List<IType> typeArguments,
                                  @Nonnull final List<CallArgument> arguments,
                                  @Nullable final TypeInference.Term expected, @Nonnull final String mismatch) {
        final AtomicReference<IFunctionReferenceFragment> instanceReference = new AtomicReference<>();
        final TypeInference callInference = new TypeInference(options.maxVariantSearchNodes());
        separateCallInferences.add(callInference);
        final SeparateCall call;
        try {
            call = inScope(scope.enterCall(callInference), () -> {
                final SeparateCall inferred = inferSeparateCall(callee, typeArguments, arguments, instanceReference);
                callInference.solve();
                return inferred;
            });
        } finally {
            separateCallInferences.remove(callInference);
        }
        // a dependent choice has no variant, so its type arguments are read only after this test
        if (callInference.hasDependentChoices()
                || call.typeArguments().get().stream().anyMatch(TypeInference::dependsOnTypeParameters)) {
            final Probe currentProbe = probe;
            Preconditions.checkState(currentProbe != null,
                    "only a probe infers a body whose calls depend on type parameters");
            currentProbe.isDependent = true;
            return callOfType(TypeInference.DEPENDENT, new Inferred(TypeInference.known(TypeInference.DEPENDENT), () -> {
                throw new IllegalStateException(PROBE_BUILDS_NOTHING);
            }), expected, mismatch);
        }
        final ImmutableList<IType> calledTypeArguments = call.typeArguments().get();
        final IFunctionFragment chosen = call.called().get();
        final IFunctionFragment called = definedFunction(chosen);
        if (called instanceof IFunctionTemplateFragment template && template.infersResultType()) {
            checkPackArguments(template.typeParameters(), calledTypeArguments);
            final IFunctionDefinitionFragment instance = inferredInstance(template, calledTypeArguments);
            instanceReference.set(IFunctionReferenceFragment.toInstance(
                    IFunctionIdentityFragment.of(template).instance(calledTypeArguments), template.parameters(),
                    instance.type()));
            return callOfType(instance.resultType(), call.call(), expected, mismatch);
        }
        if (called != chosen) {
            // the chosen variant got its result type only now, so the call is inferred again: the same key and the same
            // arguments choose the same variant, with its result type
            return separateCall(callee, typeArguments, arguments, expected, mismatch);
        }
        Preconditions.checkArgument(!IFunctionTemplateFragment.isInferredResultType(called.resultType()),
                RECURSIVE_RESULT_TYPE);
        return callOfType(TypeInference.resolve(call.call().type()), call.call(), expected, mismatch);
    }

    /**
     * Infers the callee and the arguments of a call that has an inference of its own, in the scope of that inference,
     * see {@link #separateCall}. The reference to a template instance whose result type the visitor infers is known
     * only after the inference of the call, so the callee of the call reads it then.
     *
     * @param instanceReference the reference to the template instance, which the visitor sets after the inference
     */
    @Nonnull
    private SeparateCall inferSeparateCall(@Nonnull final Scope.CalleeBinding callee,
                                           @Nullable final List<IType> typeArguments,
                                           @Nonnull final List<CallArgument> arguments,
                                           @Nonnull final AtomicReference<IFunctionReferenceFragment> instanceReference) {
        if (callee instanceof Scope.OverloadedFunctionBinding overloaded) {
            final Inferred reference = overloadedCallee(overloaded, typeArguments);
            final TypeInference.Choice choice = Objects.requireNonNull(reference.choice());
            final Inferred inferred = new Inferred(reference.type(), () -> {
                final IFunctionReferenceFragment instance = instanceReference.get();
                return instance == null ? reference.builder().get() : instance;
            }, overloaded.function().parameters(), choice);
            return new SeparateCall(inferCall(inferred, arguments, null, ARGUMENT_MISMATCH), choice::chosen, () ->
                    choice.chosen().typeParameters().isEmpty()
                            ? ImmutableList.of()
                            : choice.patternArguments()
                                    .stream()
                                    .map(TypeInference::resolve)
                                    .collect(ImmutableList.toImmutableList()));
        }
        final Scope.FunctionBinding function = (Scope.FunctionBinding)callee;
        if (typeArguments != null) {
            IGenericType.checkNotNullableTwice(function.typeParameters(), typeArguments,
                    ImmutableList.of(function.type()));
        }
        final TypeInference.Instantiation instantiation =
                inference().instantiate(function.typeParameters(), function.type());
        fixTypeArguments(instantiation, typeArguments);
        final Inferred inferred = new Inferred(instantiation.type(),
                () -> Objects.requireNonNull(instanceReference.get()), function.function().parameters());
        return new SeparateCall(inferCall(inferred, arguments, null, ARGUMENT_MISMATCH), function::function, () ->
                instantiation.typeArguments()
                        .stream()
                        .map(TypeInference::resolve)
                        .collect(ImmutableList.toImmutableList()));
    }

    /**
     * Returns a call whose type is known, in the inference of the statement around a call that has an inference of
     * its own, see {@link #separateCall}: the type must be a subtype of the type that the context requires.
     */
    @Nonnull
    private Inferred callOfType(@Nonnull final IType type, @Nonnull final Inferred call,
                                @Nullable final TypeInference.Term expected, @Nonnull final String mismatch) {
        final TypeInference.Term term = TypeInference.known(type);
        if (expected != null) {
            inference().requireSubtype(term, expected, mismatch);
        }
        return new Inferred(term, call.builder());
    }

    /**
     * Returns the template instance of a template that does not state its result type, for a call that needs it, see
     * {@link #separateCall}. The visitor checks it at once, inside the check of the call, since the call needs its
     * result type, and it keeps it in the collection of definitions, so that it checks each template instance once. A
     * template instance whose check needs another one, which needs another one, and so on, fails after the limit of
     * the nesting, see {@link FrlIrOptions#maxInstantiationDepth()}, as in {@link #checkNeededInstance}. A template
     * instance whose check needs its own result type fails.
     *
     * @param typeArguments one concrete type for each type parameter of the template
     */
    // the references of the body of the template instance read the needed template instance that the method sets, which
    // PMD does not see
    @SuppressWarnings("PMD.UnusedAssignment")
    @Nonnull
    private IFunctionDefinitionFragment inferredInstance(@Nonnull final IFunctionTemplateFragment template,
                                                         @Nonnull final ImmutableList<IType> typeArguments) {
        final IFunctionIdentityFragment identity = IFunctionIdentityFragment.of(template).instance(typeArguments);
        final Optional<IFunctionDefinitionFragment> checked = definitions.lookup(identity);
        if (checked.isPresent()) {
            return checked.get();
        }
        Preconditions.checkArgument(!inferredInstancesInCheck.contains(identity), RECURSIVE_RESULT_TYPE);
        final NeededInstance neededBy = checkedInstance;
        final NeededInstance needed = new NeededInstance(identity, template, typeArguments,
                neededBy == null ? 1 : neededBy.level() + 1, neededBy);
        final int limit = options.maxInstantiationDepth();
        if (needed.level() > limit) {
            throw new InstantiationLimitException(INSTANTIATION_LIMIT_START + limit + INSTANTIATION_LIMIT_END
                    + startOfChain(needed));
        }
        inferredInstancesInCheck.add(identity);
        checkedInstance = needed;
        try {
            final IFunctionDefinitionFragment instance = template.instantiate(typeArguments);
            definitions.register(identity, instance);
            return instance;
        } finally {
            checkedInstance = neededBy;
            inferredInstancesInCheck.remove(identity);
        }
    }

    /**
     * Infers a token of one member or of several members of a union, see {@code tagConstructor} in the grammar: with one
     * type argument, the tagged union, and the names of its tags; with two, a regular union and its member type or
     * sub-union, and no names; without type arguments, the names of tags of a tagged union that the context gives.
     *
     * @param typeArgumentsCtx the type arguments, or {@code null} if the token takes its union from its context
     * @param names the names of the tags, distinct
     * @param isTags whether the token is for several members
     */
    @Nonnull
    private Inferred token(@Nullable final FrlIrParser.TypeArgumentsContext typeArgumentsCtx,
                           @Nonnull final List<String> names, final boolean isTags) {
        Preconditions.checkArgument(isTags || names.size() <= 1, "a token for one member names at most one tag");
        if (typeArgumentsCtx == null) {
            Preconditions.checkArgument(!names.isEmpty(), TOKEN_FROM_CONTEXT);
            final TypeInference.Term term = inference().contextTag(names, isTags);
            return new Inferred(term, () -> tokenFragment(TypeInference.resolve(term), names, isTags));
        }
        final List<IType> types = typeArguments(typeArgumentsCtx);
        final IType type;
        if (types.size() == 1) {
            Preconditions.checkArgument(types.get(0) instanceof IUnionType union && !union.isRegular()
                    && !union.isNullable() && !names.isEmpty(), TAGGED_TOKEN);
            final IUnionType union = (IUnionType)types.get(0);
            final IType member = TypeInference.tagMember(union, names, isTags)
                    .orElseThrow(() -> new IllegalArgumentException(TAG_OF_UNION));
            type = isTags ? new ITagsType(union, member) : new ITagType(union, member);
        } else {
            Preconditions.checkArgument(types.size() == 2 && types.get(0) instanceof IUnionType union
                    && union.isRegular() && !union.isNullable() && names.isEmpty(), REGULAR_TOKEN);
            type = isTags ? new ITagsType(types.get(0), types.get(1)) : new ITagType(types.get(0), types.get(1));
        }
        return new Inferred(TypeInference.known(type), () -> tokenFragment(type, names, isTags));
    }

    /**
     * Builds the fragment of a token of a resolved token type, with the tags of the given names.
     */
    @Nonnull
    private static IExpressionFragment tokenFragment(@Nonnull final IType type, @Nonnull final List<String> names,
                                                     final boolean isTags) {
        final IUnionType union = (IUnionType)IGenericType.parts(type).get(0);
        final ImmutableList<IEnumType.Value> tags = names.stream()
                .map(name -> tagValue(union, name))
                .collect(ImmutableList.toImmutableList());
        return isTags
                ? new ITagsConstructorFragment((ITagsType)type, tags)
                : new ITagConstructorFragment((ITagType)type, tags.isEmpty() ? null : tags.get(0));
    }

    /**
     * Returns the tag of the given name of a tagged union.
     */
    @Nonnull
    private static IEnumType.Value tagValue(@Nonnull final IUnionType union, @Nonnull final String name) {
        return union.discriminator()
                .flatMap(discriminator -> discriminator.values()
                        .stream()
                        .filter(value -> value.name().equals(name))
                        .findFirst())
                .orElseThrow(() -> new IllegalArgumentException(TAG_OF_UNION));
    }

    /**
     * Infers the value of {@code each a} in a pack loop or in a record constructor: a variable or a parameter, whose
     * type is a record. The record is unrolled over its fields, so its type needs a known record structure, see
     * {@code TypeInference.packFields}, unless the fields are those of a pack, which only a template instance knows,
     * see {@code TypeInference.isPackRecord}.
     */
    @Nonnull
    private Inferred packValue(@Nonnull final FrlIrParser.IdentifierContext ctx) {
        final String name = name(ctx);
        final Scope.Binding binding = scope.lookupValue(name)
                .orElseThrow(() -> new IllegalArgumentException("unknown name"));
        Preconditions.checkArgument(binding instanceof Scope.VariableBinding, PACK_VALUE);
        final Scope.VariableBinding variable = (Scope.VariableBinding)binding;
        Preconditions.checkArgument(!scope.isVarOfEnclosingBody(name), VAR_OF_ENCLOSING_BODY);
        if (probe != null && scope.isDeclaredOutside(name, probe.functionScope)) {
            probe.usesOuterVariable = true;
        }
        final TypeInference.Term type = variable.owner() == null || variable.owner() == inference()
                ? variable.type()
                : TypeInference.known(TypeInference.resolve(variable.type()));
        return new Inferred(type, () -> new IVariableReferenceFragment(name, TypeInference.resolve(type)));
    }

    /**
     * Checks that the type argument of each parameter pack is the record of its fields, which is not nullable, see
     * {@link IGenericType}. The variable of a pack can bind other types, as a nullable record for an argument of a
     * nullable record type, which the inference cannot exclude.
     */
    private static void checkPackArguments(@Nonnull final List<IGenericType> typeParameters,
                                           @Nonnull final List<IType> typeArguments) {
        for (int i = 0; i < typeParameters.size(); i++) {
            if (typeParameters.get(i).isPack()) {
                Preconditions.checkArgument(typeArguments.get(i) instanceof IRecordType recordType
                        && !recordType.isNullable(), PACK_ARGUMENT);
            }
        }
    }

    /**
     * Fixes the type arguments of a reference to the types that the reference gives, if it gives any. It must give one
     * for each type parameter of the function.
     */
    private void fixTypeArguments(@Nonnull final TypeInference.Instantiation instantiation,
                                  @Nullable final List<IType> typeArguments) {
        if (typeArguments == null) {
            return;
        }
        final List<TypeInference.Term> variables = instantiation.typeArguments();
        Preconditions.checkArgument(typeArguments.size() == variables.size(), TYPE_ARGUMENTS);
        for (int i = 0; i < variables.size(); i++) {
            // a variable of a type parameter has no constraint yet
            inference().unify(variables.get(i), TypeInference.known(typeArguments.get(i)), TYPE_ARGUMENTS);
        }
    }

    /**
     * Returns the type of a literal: a new inference variable that only a type the literal can denote can satisfy. Its
     * value is created for that type once the type is known.
     */
    @Nonnull
    private Inferred literal(@Nonnull final TypeInference.LiteralKind kind,
                             @Nonnull final Function<IType, Object> valueOfType) {
        final TypeInference.Term type = inference().literal(kind);
        return new Inferred(type, () -> {
            final IType resolvedType = TypeInference.resolve(type);
            return new ILiteralFragment(valueOfType.apply(resolvedType), resolvedType);
        });
    }

    /**
     * Returns the value of a numeric literal as a value of the type that the literal has.
     */
    @Nonnull
    private static Object numericValue(@Nonnull final String text, @Nonnull final IType type) {
        // the constraint of a numeric literal only allows numeric primitive types
        final IPrimitiveType.Kind kind = ((IPrimitiveType)type).kind();
        final Object value;
        try {
            value = switch (kind) {
                case INT -> Integer.valueOf(text);
                case BIGINT -> Long.valueOf(text);
                // decimal to float to half rounds twice, which can differ from rounding once at a rounding midpoint
                case HALF -> Half.valueOf(Float.parseFloat(text));
                case FLOAT -> Float.valueOf(text);
                case DOUBLE -> Double.valueOf(text);
                default -> throw new IllegalStateException("a numeric literal must have a numeric type");
            };
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException("a literal must be in the range of its type", e);
        }
        Preconditions.checkArgument(!isInfinite(value), "a literal must be in the range of its type");
        return value;
    }

    private static boolean isInfinite(@Nonnull final Object value) {
        return (value instanceof Half half && half.isInfinite())
                || (value instanceof Float floatValue && floatValue.isInfinite())
                || (value instanceof Double doubleValue && doubleValue.isInfinite());
    }

    /**
     * Returns the string that a string literal denotes: the text between the quotes, with every escape sequence
     * replaced by the character it stands for. The lexer guarantees the form of the escape sequences.
     */
    @Nonnull
    private static String stringValue(@Nonnull final String text) {
        final StringBuilder value = new StringBuilder();
        int i = 1;
        while (i < text.length() - 1) {
            final char c = text.charAt(i);
            if (c != '\\') {
                value.append(c);
                i++;
            } else if (text.charAt(i + 1) == 'u') {
                final int end = text.indexOf('}', i);
                value.appendCodePoint(unicodeScalar(text.substring(i + 3, end)));
                i = end + 1;
            } else {
                value.append(escapedCharacter(text.charAt(i + 1)));
                i += 2;
            }
        }
        return value.toString();
    }

    private static char escapedCharacter(final char escaped) {
        return switch (escaped) {
            case '0' -> '\0';
            case 't' -> '\t';
            case 'n' -> '\n';
            case 'r' -> '\r';
            // the lexer leaves \\, \", and \', which stand for the character after the backslash
            default -> escaped;
        };
    }

    /**
     * Returns the code point that the hexadecimal digits of a Unicode escape sequence denote, the digits between the
     * braces after the backslash and the {@code u}. As in Swift, there are one to eight digits, and the code point is a
     * Unicode scalar value: a code point that is not a surrogate.
     */
    private static int unicodeScalar(@Nonnull final String digits) {
        final long codePoint = digits.length() <= 8 ? Long.parseLong(digits, 16) : -1L;
        Preconditions.checkArgument(codePoint >= 0 && codePoint <= Character.MAX_CODE_POINT
                        && (codePoint < Character.MIN_SURROGATE || codePoint > Character.MAX_SURROGATE),
                "an escape sequence \\u{...} must have one to eight hexadecimal digits of a Unicode scalar value");
        return (int)codePoint;
    }

    //
    // Types
    //

    /**
     * Creates the type without its trailing {@code ?} and then applies it, so the rules for the individual types need
     * not know whether the type is nullable. Only a parenthesized type can already be nullable at this point, as in
     * {@code (int?)?}; nullability is a property of a type rather than a wrapper around it, so that is rejected.
     */
    @Nonnull
    @Override
    public IType visitValueType(@Nonnull final FrlIrParser.ValueTypeContext ctx) {
        final IType type = (IType)visit(ctx.baseType());
        if (ctx.QUESTION() == null) {
            return type;
        }
        Preconditions.checkArgument(!type.isNullable(), "a type can be made nullable only once");
        return type.withNullability(true);
    }

    /**
     * Builds a type. Two or more value types between bars are the members of a regular union, which are not nullable:
     * the union states its nullability itself, see {@code type} in the grammar.
     */
    @Nonnull
    @Override
    public IType visitType(@Nonnull final FrlIrParser.TypeContext ctx) {
        if (ctx.valueType().size() < 2) {
            return (IType)visit(ctx.getChild(0));
        }
        final ImmutableList.Builder<IType> members = ImmutableList.builder();
        for (final FrlIrParser.ValueTypeContext member : ctx.valueType()) {
            Preconditions.checkArgument(member.QUESTION() == null, NULLABLE_UNION_MEMBER);
            members.add(visitValueType(member));
        }
        return IUnionType.regular(false, members.build());
    }

    /**
     * Builds a tagged union type. The discriminator is an enum type, and each tag is a value of it, see
     * {@code unionType} in the grammar.
     */
    @Nonnull
    @Override
    public IUnionType visitUnionType(@Nonnull final FrlIrParser.UnionTypeContext ctx) {
        final IType discriminator = type(ctx.type());
        Preconditions.checkArgument(discriminator instanceof IEnumType && !discriminator.isNullable(),
                "the discriminator of a union is an enum type that is not nullable");
        final IEnumType enumType = (IEnumType)discriminator;
        final ImmutableList.Builder<IUnionType.Member> members = ImmutableList.builder();
        for (final FrlIrParser.UnionMemberContext member : ctx.unionMember()) {
            final String name = name(member.nameAfterDot());
            final IEnumType.Value tag = enumType.values()
                    .stream()
                    .filter(value -> value.name().equals(name))
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException(
                            "the tag of a member of a union must be a value of the discriminator of the union"));
            members.add(new IUnionType.Member(tag, type(member.type())));
        }
        return IUnionType.tagged(false, enumType, members.build());
    }

    @Nonnull
    @Override
    public ITagType visitTagType(@Nonnull final FrlIrParser.TagTypeContext ctx) {
        return new ITagType(type(ctx.type(0)), type(ctx.type(1)));
    }

    @Nonnull
    @Override
    public ITagsType visitTagsType(@Nonnull final FrlIrParser.TagsTypeContext ctx) {
        return new ITagsType(type(ctx.type(0)), type(ctx.type(1)));
    }

    @Nonnull
    @Override
    public IType visitParenthesizedType(@Nonnull final FrlIrParser.ParenthesizedTypeContext ctx) {
        return type(ctx.type());
    }

    @Nonnull
    @Override
    public IPrimitiveType visitVoidType(@Nonnull final FrlIrParser.VoidTypeContext ctx) {
        return voidType();
    }

    /**
     * Resolves the name of a type: to the type parameter that the nearest enclosing function declares by that name, or
     * to the extern type or the type alias that the nearest enclosing scope declares by it; a type alias resolves to
     * the type that it stands for, with the type arguments of the use for a generic alias. A name of several parts
     * names a type that is a member of a module, see {@code Scope.lookupType}. Its nullability is applied by the
     * {@code valueType} around it, which rejects the {@code ?} after an alias of a nullable type.
     */
    @Nonnull
    @Override
    public IType visitNamedType(@Nonnull final FrlIrParser.NamedTypeContext ctx) {
        final ImmutableList<IType> typeArguments =
                ctx.typeArguments() == null ? ImmutableList.of() : typeArguments(ctx.typeArguments());
        final ImmutableList<String> name = qualifiedName(ctx.qualifiedName());
        Preconditions.checkArgument(name.size() != 1 || scope.lookupPack(name.get(0)).isEmpty(), PACK_NOT_TYPE);
        return scope.lookupType(name, typeArguments)
                .orElseThrow(() -> new IllegalArgumentException("unknown type"));
    }

    @Nonnull
    @Override
    public IPrimitiveType visitBooleanType(@Nonnull final FrlIrParser.BooleanTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitIntType(@Nonnull final FrlIrParser.IntTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitBigintType(@Nonnull final FrlIrParser.BigintTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitHalfType(@Nonnull final FrlIrParser.HalfTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.HALF, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitFloatType(@Nonnull final FrlIrParser.FloatTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.FLOAT, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitDoubleType(@Nonnull final FrlIrParser.DoubleTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.DOUBLE, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitStringType(@Nonnull final FrlIrParser.StringTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitBytesType(@Nonnull final FrlIrParser.BytesTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.BYTES, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitUuidType(@Nonnull final FrlIrParser.UuidTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.UUID, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitVersionType(@Nonnull final FrlIrParser.VersionTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.VERSION, false);
    }

    @Nonnull
    @Override
    public IRecordType visitRecordType(@Nonnull final FrlIrParser.RecordTypeContext ctx) {
        return recordType(ctx.recordTypeArguments());
    }

    /**
     * Returns the record type, not nullable, of the fields between angle brackets: those of a record type,
     * {@code record<id: int>}, or the type arguments of the long form of a record constructor,
     * {@code #record<id: int>(id: 1)}.
     */
    @Nonnull
    private IRecordType recordType(@Nonnull final FrlIrParser.RecordTypeArgumentsContext ctx) {
        final ImmutableList.Builder<IRecordType.Field> fields = ImmutableList.builder();
        boolean isExpanded = false;
        for (final FrlIrParser.RecordFieldContext field : ctx.recordField()) {
            if (field.pack == null) {
                fields.add(visitRecordField(field));
                continue;
            }
            // the expansion of a pack: in a template instance, the fields of the record of the pack, and else the pack
            final IType pack = scope.lookupPack(name(field.pack))
                    .orElseThrow(() -> new IllegalArgumentException("only a parameter pack can be expanded"));
            if (pack instanceof IRecordType packFields) {
                fields.addAll(packFields.fields());
                isExpanded = true;
            } else {
                fields.add(new IRecordType.Field(pack, Optional.empty(), Optional.empty()));
            }
        }
        final ImmutableList<IRecordType.Field> built = fields.build();
        if (isExpanded) {
            IGenericType.checkDistinctNumbers(built);
        }
        return new IRecordType(false, built);
    }

    @Nonnull
    @Override
    public IRecordType.Field visitRecordField(@Nonnull final FrlIrParser.RecordFieldContext ctx) {
        // a pack expansion can give several fields, so recordType reads it
        Preconditions.checkState(ctx.pack == null, "a pack expansion is read with its record type");
        final Optional<String> fieldName = Optional.ofNullable(ctx.identifier()).map(FrlIrFragmentVisitor::name);
        final Optional<Integer> fieldNumber = Optional.ofNullable(ctx.INTEGER_LITERAL())
                .map(number -> Integer.parseInt(number.getText()));
        return new IRecordType.Field(type(ctx.type()), fieldName, fieldNumber);
    }

    @Nonnull
    @Override
    public IArrayType visitGenericArrayType(@Nonnull final FrlIrParser.GenericArrayTypeContext ctx) {
        return new IArrayType(false, type(ctx.type()));
    }

    @Nonnull
    @Override
    public IArrayType visitShorthandArrayType(@Nonnull final FrlIrParser.ShorthandArrayTypeContext ctx) {
        return new IArrayType(false, type(ctx.type()));
    }

    /**
     * Creates a vector type. The cast cannot fail: every alternative of the rule for the element type builds a
     * primitive type.
     */
    @Nonnull
    @Override
    public IVectorType visitVectorType(@Nonnull final FrlIrParser.VectorTypeContext ctx) {
        return new IVectorType(false, ((IPrimitiveType)visit(ctx.vectorElementType())).kind(),
                Integer.parseInt(ctx.INTEGER_LITERAL().getText()));
    }

    @Nonnull
    @Override
    public IPrimitiveType visitHalfVectorElementType(@Nonnull final FrlIrParser.HalfVectorElementTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.HALF, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitFloatVectorElementType(@Nonnull final FrlIrParser.FloatVectorElementTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.FLOAT, false);
    }

    @Nonnull
    @Override
    public IPrimitiveType visitDoubleVectorElementType(@Nonnull final FrlIrParser.DoubleVectorElementTypeContext ctx) {
        return new IPrimitiveType(IPrimitiveType.Kind.DOUBLE, false);
    }

    /**
     * Builds an enum type. A value without a number gets the number of the value before it plus 1, and the first value
     * without a number before it gets 0, see {@code enumType} in the grammar.
     */
    @Nonnull
    @Override
    public IEnumType visitEnumType(@Nonnull final FrlIrParser.EnumTypeContext ctx) {
        final ImmutableList.Builder<IEnumType.Value> values = ImmutableList.builder();
        long next = 0;
        for (final FrlIrParser.EnumValueContext value : ctx.enumValue()) {
            final long number = value.integer() == null ? next : Integer.parseInt(value.integer().getText());
            Preconditions.checkArgument(number <= Integer.MAX_VALUE,
                    "the number of an enum value that leaves out its number must fit in an int");
            values.add(new IEnumType.Value(name(value.identifier()), (int)number));
            next = number + 1;
        }
        return new IEnumType(false, values.build());
    }

    /**
     * Creates a function type from {@code function<...>}, which lists the parameter types followed by the result type.
     */
    @Nonnull
    @Override
    public IFunctionType visitGenericFunctionType(@Nonnull final FrlIrParser.GenericFunctionTypeContext ctx) {
        final ImmutableList<IType> types = types(ctx.typeList());
        return new IFunctionType(false, types.subList(0, types.size() - 1), types.get(types.size() - 1));
    }

    @Nonnull
    @Override
    public IFunctionType visitArrowFunctionType(@Nonnull final FrlIrParser.ArrowFunctionTypeContext ctx) {
        final ImmutableList<IType> parameterTypes = ctx.typeList() == null ? ImmutableList.of() : types(ctx.typeList());
        return new IFunctionType(false, parameterTypes, type(ctx.type()));
    }

    @Nonnull
    @Override
    public IStreamType visitStreamType(@Nonnull final FrlIrParser.StreamTypeContext ctx) {
        return new IStreamType(type(ctx.type()));
    }

    @Nonnull
    @Override
    public IMetaType visitMetaType(@Nonnull final FrlIrParser.MetaTypeContext ctx) {
        return new IMetaType(type(ctx.type()));
    }

    //
    // Helpers
    //

    /**
     * Builds the type that a {@code type} rule denotes. The cast cannot fail: every alternative of the rule builds a
     * type.
     */
    @Nonnull
    private IType type(@Nonnull final FrlIrParser.TypeContext ctx) {
        return (IType)visit(ctx);
    }

    @Nonnull
    private ImmutableList<IType> types(@Nonnull final FrlIrParser.TypeListContext ctx) {
        return ctx.type().stream().map(this::type).collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the result type of a function definition or a closure that produces no value.
     */
    @Nonnull
    private static IPrimitiveType voidType() {
        return new IPrimitiveType(IPrimitiveType.Kind.VOID, false);
    }

    /**
     * Returns the inference that types the expressions of the current scope. Expressions occur only in statements, and
     * the scope of every statement has an inference.
     */
    @Nonnull
    private TypeInference inference() {
        final TypeInference inference = scope.inference();
        if (inference == null) {
            throw new IllegalStateException("an expression is inferred only as part of a statement");
        }
        return inference;
    }

    /**
     * Runs a step in a scope nested in the current one, and returns to the current scope afterwards, also if the step
     * fails.
     */
    @Nonnull
    private <R> R inScope(@Nonnull final Scope nestedScope, @Nonnull final Supplier<R> step) {
        scope = nestedScope;
        try {
            return step.get();
        } finally {
            scope = scope.exit();
        }
    }

    /**
     * Runs a step in a given scope, and then restores the current scope. {@link #inScope} restores the enclosing scope
     * of the scope of its step instead, which is the current scope only if the scope of the step is nested directly in
     * the current scope. This method also works for the scope of a function that is nested in the scope that declares
     * the function, see {@link #declareVariant} and {@link #defined}.
     */
    // the step reads the scope that the method sets, which PMD does not see
    @SuppressWarnings("PMD.UnusedAssignment")
    private <R> R inDeclaringScope(@Nonnull final Scope otherScope, @Nonnull final Supplier<R> step) {
        final Scope caller = scope;
        scope = otherScope;
        try {
            return step.get();
        } finally {
            scope = caller;
        }
    }

    /**
     * Returns the name that an identifier denotes, see {@link ParserHelpers#readName}.
     */
    @Nonnull
    static String name(@Nonnull final FrlIrParser.IdentifierContext ctx) {
        return ParserHelpers.readName(ctx.getText());
    }

    /**
     * Returns the name that the name after a dot denotes: the name of its identifier, or its keyword, which is a name
     * there without backticks.
     */
    @Nonnull
    static String name(@Nonnull final FrlIrParser.NameAfterDotContext ctx) {
        return ctx.identifier() == null ? ctx.keyword().getText() : name(ctx.identifier());
    }

    //
    // The visitors of statements and expressions, whose fragments are built once their inference is solved
    //

    /**
     * Infers a statement, with one method for each alternative of the {@code statement} rule. Each method states the
     * equations of the statement in the inference of the current scope, and it declares the names of the statement.
     * It returns a {@link PendingStatement}: a builder for the fragment, and the term of the value if the statement is
     * an expression.
     *
     * <p>Example: for {@code let a = 42}, the visitor makes the variable {@code vL} of the literal, and it declares
     * {@code a} with the term {@code vL}. In a function body, the statement has its own inference. So {@code solve()}
     * gives {@code vL := int} before the next statement. In a closure, the statement uses the inference of the
     * statement around the closure. So a later statement {@code h(a)} with {@code h(y: bigint)} can still give
     * {@code vL := bigint}.</p>
     */
    private final class StatementInferenceVisitor extends FrlIrParserBaseVisitor<PendingStatement> {
        /**
         * The expected type of the value of the statement, if the statement is the last one of the body of a closure
         * whose value has an expected type. Example: in {@code let f = { () -> bigint in 42 }}, the statement
         * {@code 42} has the expected type {@code bigint}. A function gives its value only with a return, so the
         * statements of its body have no expected type.
         */
        @Nullable
        private final TypeInference.Term expectedValue;
        /**
         * Whether the statement has its own inference, as a statement of a program or of a function body has. If it
         * has, the statements of the blocks of an if or a for also get their own inferences. So a statement in such a
         * block gets the same types as at the place of the if or the for.
         */
        private final boolean hasOwnInference;

        private StatementInferenceVisitor(@Nullable final TypeInference.Term expectedValue,
                                          final boolean hasOwnInference) {
            this.expectedValue = expectedValue;
            this.hasOwnInference = hasOwnInference;
        }

        @Nonnull
        @Override
        public PendingStatement visitFunctionDefinitionStatement(
                @Nonnull final FrlIrParser.FunctionDefinitionStatementContext ctx) {
            return PendingStatement.built(functionDefinition(ctx.functionDefinition()));
        }

        @Nonnull
        @Override
        public PendingStatement visitFunctionDeclarationStatement(
                @Nonnull final FrlIrParser.FunctionDeclarationStatementContext ctx) {
            return PendingStatement.built(functionDeclaration(ctx.functionDeclaration()));
        }

        @Nonnull
        @Override
        public PendingStatement visitOverloadedFunctionStatement(
                @Nonnull final FrlIrParser.OverloadedFunctionStatementContext ctx) {
            return PendingStatement.built(overloadedFunction(ctx.overloadedFunctionDeclaration()));
        }

        @Nonnull
        @Override
        public PendingStatement visitTypeDeclarationStatement(
                @Nonnull final FrlIrParser.TypeDeclarationStatementContext ctx) {
            return PendingStatement.built(typeDeclaration(ctx.typeDeclaration()));
        }

        @Nonnull
        @Override
        public PendingStatement visitTypeAliasStatement(@Nonnull final FrlIrParser.TypeAliasStatementContext ctx) {
            return PendingStatement.built(typeAlias(ctx.typeAlias()));
        }

        @Nonnull
        @Override
        public PendingStatement visitPackageStatement(@Nonnull final FrlIrParser.PackageStatementContext ctx) {
            return PendingStatement.built(packageStatement(ctx));
        }

        @Nonnull
        @Override
        public PendingStatement visitModuleStatement(@Nonnull final FrlIrParser.ModuleStatementContext ctx) {
            return PendingStatement.built(module(ctx.moduleDeclaration()));
        }

        @Nonnull
        @Override
        public PendingStatement visitImportStatement(@Nonnull final FrlIrParser.ImportStatementContext ctx) {
            return PendingStatement.built(importStatement(ctx.importDeclaration()));
        }

        /**
         * Infers a let. The variable is declared after its expression is inferred, so the expression cannot
         * refer to it. The type of the variable is the type that the text states, or else the type of the expression.
         */
        @Nonnull
        @Override
        public PendingStatement visitLetStatement(@Nonnull final FrlIrParser.LetStatementContext ctx) {
            final FrlIrParser.LetDeclarationContext let = ctx.letDeclaration();
            final IType statedType = let.type() == null ? null : type(let.type());
            final Inferred value = infer(let.expression(),
                    statedType == null ? null : TypeInference.known(statedType),
                    "the expression of a let must be of the type stated for the variable or of a "
                            + "subtype of it");
            final String name = name(let.identifier());
            scope.declareVariable(name, statedType == null ? value.type() : TypeInference.known(statedType));
            return new PendingStatement(() -> {
                final IExpressionFragment expression = value.builder().get();
                return new ILetFragment(name, statedType == null ? expression.type() : statedType, expression);
            }, null);
        }

        /**
         * Infers a var, as a let: the variable is declared after its expression is inferred, and its type is the type
         * that the text states, or else the type of the expression. The fragment checks that the type has no function
         * type and no stream type in it, once the inference is solved.
         */
        @Nonnull
        @Override
        public PendingStatement visitVarStatement(@Nonnull final FrlIrParser.VarStatementContext ctx) {
            final FrlIrParser.VarDeclarationContext var = ctx.varDeclaration();
            final IType statedType = var.type() == null ? null : type(var.type());
            final Inferred value = infer(var.expression(),
                    statedType == null ? null : TypeInference.known(statedType),
                    "the expression of a var must be of the type stated for the variable or of a subtype of it");
            final String name = name(var.identifier());
            scope.declareVar(name, statedType == null ? value.type() : TypeInference.known(statedType));
            return new PendingStatement(() -> {
                final IExpressionFragment expression = value.builder().get();
                return new IVarFragment(name, statedType == null ? expression.type() : statedType, expression);
            }, null);
        }

        /**
         * Infers an assignment. The name stands for a var of the current body, and the type of the variable is the
         * context of the value, so the value can be of a subtype of it. As for a reference, the term of the variable is
         * the term itself if the current inference declares the variable, and a copy of its resolved type otherwise.
         */
        @Nonnull
        @Override
        public PendingStatement visitAssignmentStatement(@Nonnull final FrlIrParser.AssignmentStatementContext ctx) {
            final FrlIrParser.AssignmentContext assignment = ctx.assignment();
            final String name = name(assignment.identifier());
            final Scope.Binding binding = scope.lookupValue(name)
                    .orElseThrow(() -> new IllegalArgumentException("unknown name"));
            Preconditions.checkArgument(binding instanceof Scope.VariableBinding variable && variable.isVar(),
                    "only the variable of a var can get a new value");
            Preconditions.checkArgument(!scope.isVarOfEnclosingBody(name), VAR_OF_ENCLOSING_BODY);
            final Scope.VariableBinding variable = (Scope.VariableBinding)binding;
            final TypeInference.Term type = variable.owner() == null || variable.owner() == inference()
                    ? variable.type()
                    : TypeInference.known(TypeInference.resolve(variable.type()));
            final Inferred value = infer(assignment.expression(), type,
                    "the value of an assignment must be of the type of its variable or of a subtype of it");
            return new PendingStatement(() -> new IAssignmentFragment(name, TypeInference.resolve(type),
                    value.builder().get()), null);
        }

        /**
         * Infers a yield. The element type of the stream of the enclosing stream block is the context of the value, so
         * that, as for an argument, a literal or a closure takes its type from it.
         */
        @Nonnull
        @Override
        public PendingStatement visitYieldStatement(@Nonnull final FrlIrParser.YieldStatementContext ctx) {
            final TypeInference.Term elementType = scope.yieldElementType();
            if (elementType == null) {
                throw new IllegalArgumentException(YIELD_OUTSIDE_STREAM);
            }
            final Inferred value = infer(ctx.yieldValue().expression(), elementType,
                    "a yielded value must be of the element type of its stream or of a subtype of it");
            return new PendingStatement(() -> new IYieldFragment(value.builder().get()), null);
        }

        /**
         * Infers a yield break, which can be where a yield can be. Its reason, if it has one, is a {@code stopReason},
         * which is the context of the reason.
         */
        @Nonnull
        @Override
        public PendingStatement visitYieldBreakStatement(@Nonnull final FrlIrParser.YieldBreakStatementContext ctx) {
            if (scope.yieldElementType() == null) {
                throw new IllegalArgumentException(YIELD_OUTSIDE_STREAM);
            }
            final FrlIrParser.ExpressionContext reason = ctx.yieldBreak().expression();
            if (reason == null) {
                return PendingStatement.built(new IYieldBreakFragment(null));
            }
            final Inferred inferredReason = infer(reason, TypeInference.known(IConsumeFragment.STOP_REASON_TYPE),
                    "the reason of a yield break must be a stopReason");
            return new PendingStatement(() -> new IYieldBreakFragment(inferredReason.builder().get()), null);
        }

        /**
         * Infers a return, which leaves the function or the closure whose body it is in, see
         * {@code Scope.returnTarget()}. The result type of that function or closure is the context of the value. A
         * return without a value requires the result type to be {@code void}. In a closure whose result type is not
         * known yet, this makes it {@code void}, and a return with a value makes it the type of the value. In the probe
         * of a function that does not state its result type, the return gives its value to the target instead, see
         * {@link #collectedReturn}.
         */
        @Nonnull
        @Override
        public PendingStatement visitReturnStatement(@Nonnull final FrlIrParser.ReturnStatementContext ctx) {
            final Scope.ReturnTarget target = scope.returnTarget();
            if (target == null) {
                throw new IllegalArgumentException(RETURN_OUTSIDE_BODY);
            }
            final FrlIrParser.ExpressionContext value = ctx.returnValue().expression();
            final Scope.ReturnValues values = target.values();
            if (values != null) {
                return collectedReturn(values, value);
            }
            if (value == null) {
                inference().unify(target.resultType(), TypeInference.known(voidType()),
                        "a return needs a value unless the result type of its function or closure is void");
                return PendingStatement.built(new IReturnFragment(null));
            }
            Preconditions.checkArgument(!TypeInference.isResolved(target.resultType())
                            || !TypeInference.resolve(target.resultType()).isVoid(),
                    "a return has no value if the result type of its function or closure is void");
            target.addValueReturn();
            final Inferred inferredValue = infer(value, target.resultType(), RETURN_VALUE_MISMATCH);
            return new PendingStatement(() -> new IReturnFragment(inferredValue.builder().get()), null);
        }

        /**
         * Collects the value of a return of a function that does not state its result type, in a probe of its body,
         * see {@link FrlIrFragmentVisitor#inferredResultType}. The probe infers a value with a type of its own without
         * a context. It infers another value without a context only if the target asks for that, see
         * {@code Scope.ReturnValues.infersContextValues()}, because such a value, as {@code .RED}, can need the result
         * type as its context. A probe builds nothing.
         *
         * @param value the value of the return, or {@code null} if it has none
         */
        @Nonnull
        private PendingStatement collectedReturn(@Nonnull final Scope.ReturnValues values,
                                                 @Nullable final FrlIrParser.ExpressionContext value) {
            if (value != null) {
                if (hasOwnType(value)) {
                    values.addOwnType(infer(value, null, RETURN_VALUE_MISMATCH).type());
                } else if (isNullLiteral(value)) {
                    values.addNull();
                } else if (values.infersContextValues()) {
                    values.addContextValueType(infer(value, null, RETURN_VALUE_MISMATCH).type());
                } else {
                    values.addContextValue();
                }
            }
            return new PendingStatement(() -> {
                throw new IllegalStateException(PROBE_BUILDS_NOTHING);
            }, null);
        }

        /**
         * Infers a continue, which ends the value case of the innermost consume around it, and which gives the state of
         * that consume for the next element, see {@code Scope.continueState()}. The type of the state is the context
         * of the value.
         */
        @Nonnull
        @Override
        public PendingStatement visitContinueStatement(@Nonnull final FrlIrParser.ContinueStatementContext ctx) {
            final FrlIrParser.ExpressionContext expression = ctx.continueValue().expression();
            if (expression == null) {
                // a continue without a value belongs to the innermost loop, see Scope.loopKind()
                final Scope.LoopKind loopKind = scope.loopKind();
                Preconditions.checkArgument(loopKind != Scope.LoopKind.CONSUME_WITH_STATE, CONTINUE_NEEDS_STATE);
                Preconditions.checkArgument(loopKind != Scope.LoopKind.NONE, LOOP_CONTROL_PLACE);
                return PendingStatement.built(new IContinueLoopFragment());
            }
            final TypeInference.Term state = scope.continueState();
            if (state == null) {
                throw new IllegalArgumentException(CONTINUE_PLACE);
            }
            final Inferred value = infer(expression, state, CONTINUE_VALUE);
            return new PendingStatement(() -> new IContinueFragment(value.builder().get()), null);
        }

        /**
         * Infers a break, which leaves the innermost loop around it, see {@code Scope.loopKind()}.
         */
        @Nonnull
        @Override
        public PendingStatement visitBreakStatement(@Nonnull final FrlIrParser.BreakStatementContext ctx) {
            Preconditions.checkArgument(scope.loopKind() != Scope.LoopKind.NONE, LOOP_CONTROL_PLACE);
            return PendingStatement.built(new IBreakFragment());
        }

        @Nonnull
        @Override
        public PendingStatement visitIfStatement(@Nonnull final FrlIrParser.IfStatementContext ctx) {
            final Supplier<IControlFlowFragment> conditional = conditional(ctx.conditional());
            return new PendingStatement(conditional::get, null);
        }

        /**
         * Infers an if or an if let, also one that follows an {@code else}, which becomes the only statement of the
         * else block. The condition of an if is a boolean, which is its context. The condition of an else if joins
         * the inference of the if, as the condition of the if does; the two conditions share no inference variables,
         * so their types are those that each would have on its own.
         *
         * <p>The value of an if let has a type of its own, see {@link #hasOwnType}, and that type must be nullable. A
         * literal, {@code null}, an enum value, a closure, a stream block, and a constructor take their type from their
         * context, so they would be nullable there, and they would never be null, or always: {@code if let x = 5} is an
         * error, as in Swift. The variable has the type of the value without the nullability, and it is declared in a
         * scope of the then block, as the variable of a for loop is. As for a for loop, an if let with an inference of its own
         * solves it before it infers the then block, so that the variable has a {@code Known} term.</p>
         */
        @Nonnull
        private Supplier<IControlFlowFragment> conditional(@Nonnull final FrlIrParser.ConditionalContext ctx) {
            if (ctx.binding == null) {
                final Inferred condition = infer(ctx.conditionExpression(),
                        TypeInference.known(new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false)),
                        "the condition of an if must be a boolean");
                final Supplier<IBlockFragment> thenBlock = block(ctx.thenBlock);
                final Supplier<IBlockFragment> elseBlock = elseBlock(ctx);
                return () -> new IIfFragment(condition.builder().get(), thenBlock.get(),
                        elseBlock == null ? null : elseBlock.get());
            }
            Preconditions.checkArgument(hasOwnType(ctx.conditionExpression()), IF_LET_VALUE);
            final TypeInference inference = inference();
            final Inferred value = infer(ctx.conditionExpression(), null, IF_LET_VALUE);
            final TypeInference.Term valueType = inference.unknown();
            inference.unify(value.type(), TypeInference.nullable(valueType), IF_LET_VALUE);
            final TypeInference.Term variableType;
            if (hasOwnInference) {
                inference.solve();
                variableType = TypeInference.known(TypeInference.resolve(valueType));
            } else {
                variableType = valueType;
            }
            final String variable = name(ctx.binding);
            final Supplier<IBlockFragment> thenBlock = inScope(blockScope(), () -> {
                scope.declareVariable(variable, variableType);
                return block(ctx.thenBlock);
            });
            final Supplier<IBlockFragment> elseBlock = elseBlock(ctx);
            return () -> new IIfLetFragment(variable, value.builder().get(), thenBlock.get(),
                    elseBlock == null ? null : elseBlock.get());
        }

        /**
         * Infers the else block of an if or an if let: the block after {@code else}, or the else if, which becomes the
         * only statement of the else block.
         *
         * @return the else block, or {@code null} if there is none
         */
        @Nullable
        private Supplier<IBlockFragment> elseBlock(@Nonnull final FrlIrParser.ConditionalContext ctx) {
            if (ctx.elseIf != null) {
                final Supplier<IControlFlowFragment> elseIf =
                        inScope(scope.enterBlock(), () -> conditional(ctx.elseIf));
                return () -> new ICheckedBlockFragment(ImmutableList.of(elseIf.get()));
            }
            return ctx.elseBlock == null ? null : block(ctx.elseBlock);
        }

        /**
         * Infers a pack loop, {@code for x in repeat each a { }}, see {@code packLoop} in the grammar. The loop is
         * unrolled: the visitor infers the block once for each field of the records, with the variables declared as
         * the fields at that position, of their types. Each copy becomes a block statement, which runs once, in order,
         * in a scope of its own, and which first declares the variables as lets of field accesses, see
         * {@link IBlockStatementFragment}. One more block statement holds all copies, so that the loop is one
         * statement. The copies after a copy that cannot complete normally, because it always returns, can never run,
         * so the loop has no such copies.
         *
         * <p>At the definition of a template, a record of a pack has no known fields, see
         * {@code TypeInference.isPackRecord}. Then the visitor infers the block once, with the variables of the
         * dependent type, so that the parts of the block that do not depend on the pack are checked at the
         * definition; such a statement is never built, see {@link Probe}.</p>
         */
        @Nonnull
        @Override
        public PendingStatement visitPackLoopStatement(@Nonnull final FrlIrParser.PackLoopStatementContext ctx) {
            final FrlIrParser.PackLoopContext loop = ctx.packLoop();
            final ImmutableList<String> variables = loop.variables.stream()
                    .map(FrlIrFragmentVisitor::name)
                    .collect(ImmutableList.toImmutableList());
            Preconditions.checkArgument(variables.size() == loop.values.size()
                    && variables.stream().distinct().count() == variables.size(), PACK_LOOP_VARIABLES);
            final ImmutableList<Inferred> values = loop.values.stream()
                    .map(FrlIrFragmentVisitor.this::packValue)
                    .collect(ImmutableList.toImmutableList());
            if (values.stream().anyMatch(value -> TypeInference.isPackRecord(value.type()))) {
                Preconditions.checkState(probe != null, "only the body of a template has records of packs");
                inScope(scope.enterPackLoop(!hasOwnInference), () -> {
                    variables.forEach(variable ->
                            scope.declareVariable(variable, TypeInference.known(TypeInference.DEPENDENT)));
                    return block(loop.block());
                });
                return new PendingStatement(() -> {
                    throw new IllegalStateException(PROBE_BUILDS_NOTHING);
                }, null);
            }
            final TypeInference inference = inference();
            final ImmutableList<List<TypeInference.PackField>> fields = values.stream()
                    .map(value -> inference.packFields(value.type()))
                    .collect(ImmutableList.toImmutableList());
            final int length = fields.get(0).size();
            Preconditions.checkArgument(fields.stream().allMatch(record -> record.size() == length),
                    PACK_LOOP_LENGTHS);
            if (hasOwnInference) {
                inference.solve();
            }
            final ImmutableList.Builder<Supplier<IStatementFragment>> copies = ImmutableList.builder();
            for (int position = 0; position < length; position++) {
                final int ordinal = position;
                final ImmutableList<TypeInference.Term> types = fields.stream()
                        .map(record -> record.get(ordinal).type())
                        .map(type -> hasOwnInference ? TypeInference.known(TypeInference.resolve(type)) : type)
                        .collect(ImmutableList.toImmutableList());
                final Supplier<IBlockFragment> body = inScope(scope.enterPackLoop(!hasOwnInference), () -> {
                    for (int i = 0; i < variables.size(); i++) {
                        scope.declareVariable(variables.get(i), types.get(i));
                    }
                    return block(loop.block());
                });
                copies.add(() -> {
                    final ImmutableList.Builder<IStatementFragment> statements = ImmutableList.builder();
                    for (int i = 0; i < variables.size(); i++) {
                        statements.add(new ILetFragment(variables.get(i), TypeInference.resolve(types.get(i)),
                                new IFieldAccessFragment(values.get(i).builder().get(), ordinal)));
                    }
                    statements.addAll(body.get().statements());
                    return new IBlockStatementFragment(new ICheckedBlockFragment(statements.build()));
                });
            }
            final ImmutableList<Supplier<IStatementFragment>> built = copies.build();
            return new PendingStatement(() -> {
                final ImmutableList.Builder<IStatementFragment> statements = ImmutableList.builder();
                for (final Supplier<IStatementFragment> copy : built) {
                    final IStatementFragment statement = copy.get();
                    statements.add(statement);
                    if (!((IBlockStatementFragment)statement).block().completesNormally()) {
                        // a copy that always returns ends the loop, so the copies after it can never run, and a
                        // block has no statement after one that cannot complete normally
                        break;
                    }
                }
                return new IBlockStatementFragment(new ICheckedBlockFragment(statements.build()));
            }, null);
        }

        /**
         * Infers a for loop. The sequence is an array, and the element type of the array is the type of the loop
         * variable. The visitor declares the variable after it infers the sequence, so the sequence cannot refer to
         * it. The variable is in a scope of the loop, and the body is in a scope nested in it, as for the parameters
         * of a closure.
         *
         * <p>If the loop has its own inference, the statements of the body get their own inferences too. Then the
         * visitor calls {@code solve()} for the loop before it infers the body, and the variable gets a {@code Known}
         * term. Example: with {@code numbers<T>(x: T) -> [T]}, the loop {@code for x in numbers(1) { h(x) }} in a
         * function body makes {@code x} an int, so {@code h(y: bigint)} fails. In a closure, the body uses the
         * inference of the loop, and {@code h(x)} makes {@code x} a bigint.</p>
         */
        @Nonnull
        @Override
        public PendingStatement visitForStatement(@Nonnull final FrlIrParser.ForStatementContext ctx) {
            final FrlIrParser.ForLoopContext loop = ctx.forLoop();
            final TypeInference inference = inference();
            final TypeInference.Term elementType = inference.unknown();
            // an equation, not a subtype requirement: the variable has the element type of the array itself
            final String arrayMismatch = "a for loop must iterate over an array that is not nullable";
            final Inferred sequence = infer(loop.conditionExpression(), null, arrayMismatch);
            inference.unify(sequence.type(), inference.array(elementType), arrayMismatch);
            final TypeInference.Term variableType;
            if (hasOwnInference) {
                inference.solve();
                variableType = TypeInference.known(TypeInference.resolve(elementType));
            } else {
                variableType = elementType;
            }
            final String variable = name(loop.identifier());
            final Supplier<IBlockFragment> body = inScope(scope.enterForLoop(!hasOwnInference), () -> {
                scope.declareVariable(variable, variableType);
                return block(loop.block());
            });
            return new PendingStatement(() -> new IForFragment(variable, sequence.builder().get(), body.get()), null);
        }

        /**
         * Infers a while loop. The condition is a boolean, which is its context. The body is typed as the block of an
         * if, in a scope of the loop, which a break or a continue in the body belongs to.
         */
        @Nonnull
        @Override
        public PendingStatement visitWhileStatement(@Nonnull final FrlIrParser.WhileStatementContext ctx) {
            final FrlIrParser.WhileLoopContext loop = ctx.whileLoop();
            final Inferred condition = infer(loop.conditionExpression(),
                    TypeInference.known(new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false)),
                    "the condition of a while loop must be a boolean");
            final Supplier<IBlockFragment> body = inScope(scope.enterWhileLoop(!hasOwnInference),
                    () -> block(loop.block()));
            return new PendingStatement(() -> new IWhileFragment(condition.builder().get(), body.get()), null);
        }

        /**
         * Infers a switch. Its value has no context. The builder looks up the names of the cases among the values of
         * the enum type of the value, once the value is typed, and the switch itself checks that its cases name every
         * value of the enum type or that it has a default case. The statements of the cases are typed as those of the
         * blocks of an if, see {@link #block(FrlIrParser.BlockContext)}.
         */
        @Nonnull
        @Override
        public PendingStatement visitSwitchStatement(@Nonnull final FrlIrParser.SwitchStatementContext ctx) {
            final FrlIrParser.EnumSwitchContext enumSwitch = ctx.enumSwitch();
            final String mismatch = "the value of a switch must be an enum value";
            final Inferred value = infer(enumSwitch.conditionExpression(), null, mismatch);
            final ImmutableList.Builder<List<String>> names = ImmutableList.builder();
            final ImmutableList.Builder<Supplier<IBlockFragment>> bodies = ImmutableList.builder();
            for (final FrlIrParser.SwitchCaseContext switchCase : enumSwitch.switchCase()) {
                names.add(switchCase.nameAfterDot()
                        .stream()
                        .map(FrlIrFragmentVisitor::name)
                        .collect(ImmutableList.toImmutableList()));
                bodies.add(block(switchCase.statements()));
            }
            final Supplier<IBlockFragment> defaultBody =
                    enumSwitch.defaultCase() == null ? null : block(enumSwitch.defaultCase().statements());
            final List<List<String>> caseNames = names.build();
            final List<Supplier<IBlockFragment>> caseBodies = bodies.build();
            return new PendingStatement(() -> {
                final IExpressionFragment builtValue = value.builder().get();
                if (!(builtValue.type() instanceof IEnumType enumType)) {
                    throw new IllegalArgumentException(mismatch);
                }
                final ImmutableList.Builder<ISwitchFragment.Case> cases = ImmutableList.builder();
                for (int i = 0; i < caseNames.size(); i++) {
                    cases.add(new ISwitchFragment.Case(caseNames.get(i)
                            .stream()
                            .map(name -> enumValue(enumType, name))
                            .collect(ImmutableList.toImmutableList()), caseBodies.get(i).get()));
                }
                return new ISwitchFragment(builtValue, cases.build(), defaultBody == null ? null : defaultBody.get());
            }, null);
        }

        /**
         * Infers a consume, which can be where a yield can be, since its stopped case stops or ends the stream block
         * that it is in. The consumed expression is a stream, whose element type is the type of the binding of the
         * value case; the binding of the stopped case is a {@code stopReason}. The consume itself checks that the
         * stopped case ends with a yield break on every path once it is built.
         *
         * <p>The initial value of a state has the type stated for the state as its context, or none, as the
         * expression of a let. The type of the state is the stated type, or else the type of the initial
         * value. Every case can read it, and it is the expected type of the value of a continue in the value case, see
         * {@code Scope.enterConsumeCase}, so a continue can give a value of a subtype of it. The consume
         * itself checks that the value case of a consume with a state ends with a continue or a yield break on every
         * path.</p>
         */
        @Nonnull
        @Override
        public PendingStatement visitConsumeStatement(@Nonnull final FrlIrParser.ConsumeStatementContext ctx) {
            if (scope.yieldElementType() == null) {
                throw new IllegalArgumentException(CONSUME_OUTSIDE_STREAM);
            }
            final FrlIrParser.ConsumeLoopContext loop = ctx.consumeLoop();
            final TypeInference inference = inference();
            final TypeInference.Term elementType = inference.unknown();
            // an equation, not a subtype requirement: the binding of the value case has the element type of the stream
            // itself
            final String streamMismatch = "a consume must consume a stream";
            final Inferred stream = infer(loop.conditionExpression(), null, streamMismatch);
            inference.unify(stream.type(), inference.stream(elementType), streamMismatch);
            final FrlIrParser.ConsumeStateContext stateContext = loop.consumeState();
            final String stateName = stateContext == null ? null : name(stateContext.identifier());
            final IType statedType = stateContext == null || stateContext.type() == null
                    ? null
                    : type(stateContext.type());
            final Inferred initialValue = stateContext == null
                    ? null
                    : infer(stateContext.conditionExpression(),
                            statedType == null ? null : TypeInference.known(statedType), CONSUME_STATE);
            final TypeInference.Term stateType;
            if (initialValue == null) {
                stateType = null;
            } else {
                stateType = statedType == null ? initialValue.type() : TypeInference.known(statedType);
            }
            Supplier<IConsumeFragment.Case> valueCase = null;
            Supplier<IConsumeFragment.Case> endCase = null;
            Supplier<IConsumeFragment.Case> stoppedCase = null;
            for (final FrlIrParser.ConsumeCaseContext consumeCase : loop.consumeCase()) {
                switch (name(consumeCase.kind)) {
                    case "value" -> {
                        Preconditions.checkArgument(valueCase == null && consumeCase.binding != null, CONSUME_CASES);
                        valueCase = consumeCase(consumeCase, elementType, stateName, stateType, stateType,
                                stateType == null ? Scope.LoopKind.CONSUME : Scope.LoopKind.CONSUME_WITH_STATE);
                    }
                    case "end" -> {
                        Preconditions.checkArgument(endCase == null && consumeCase.binding == null, CONSUME_CASES);
                        endCase = consumeCase(consumeCase, null, stateName, stateType, null, Scope.LoopKind.NONE);
                    }
                    case "stopped" -> {
                        Preconditions.checkArgument(stoppedCase == null && consumeCase.binding != null, CONSUME_CASES);
                        stoppedCase = consumeCase(consumeCase, TypeInference.known(IConsumeFragment.STOP_REASON_TYPE),
                                stateName, stateType, null, Scope.LoopKind.NONE);
                    }
                    default -> throw new IllegalArgumentException(CONSUME_CASES);
                }
            }
            Preconditions.checkArgument(valueCase != null && stoppedCase != null, CONSUME_CASES);
            final Supplier<IConsumeFragment.Case> value = valueCase;
            final Supplier<IConsumeFragment.Case> end = endCase;
            final Supplier<IConsumeFragment.Case> stopped = stoppedCase;
            final boolean isGuarded = loop.GUARDED() != null;
            return new PendingStatement(() -> new IConsumeFragment(stream.builder().get(),
                    initialValue == null ? null : state(Objects.requireNonNull(stateName), statedType, initialValue),
                    value.get(), end == null ? null : end.get(), stopped.get(), isGuarded), null);
        }

        /**
         * Builds the state of a consume. Its type is the type that the text states, or else the type of the initial
         * value.
         */
        @Nonnull
        private IConsumeFragment.State state(@Nonnull final String name, @Nullable final IType statedType,
                                             @Nonnull final Inferred initialValue) {
            final IExpressionFragment value = initialValue.builder().get();
            return new IConsumeFragment.State(name, statedType == null ? value.type() : statedType, value);
        }

        /**
         * Infers a case of a consume. The state of the consume, if it has one, and the binding of the case, if it has
         * one, are declared in a scope of the case, which the statements of the case are nested in.
         *
         * @param bindingType the type of the binding, or {@code null} if the case binds nothing
         * @param stateName the name of the state of the consume, or {@code null} if it has none
         * @param stateType the type of the state of the consume, or {@code null} if it has none
         * @param continueState the type of the state that a continue in the case gives: the type of the state for the
         *        value case of a consume with a state, and {@code null} for the other cases, which cannot continue
         * @param loopKind the kind of loop that a break or a continue without a value in the case belongs to
         */
        @Nonnull
        private Supplier<IConsumeFragment.Case> consumeCase(@Nonnull final FrlIrParser.ConsumeCaseContext ctx,
                                                            @Nullable final TypeInference.Term bindingType,
                                                            @Nullable final String stateName,
                                                            @Nullable final TypeInference.Term stateType,
                                                            @Nullable final TypeInference.Term continueState,
                                                            @Nonnull final Scope.LoopKind loopKind) {
            final String binding = ctx.binding == null ? null : name(ctx.binding);
            final PendingStatements statements = inScope(scope.enterConsumeCase(continueState, loopKind), () -> {
                if (stateName != null) {
                    scope.declareVariable(stateName, Objects.requireNonNull(stateType));
                }
                if (binding != null) {
                    scope.declareVariable(binding, Objects.requireNonNull(bindingType));
                }
                return inScope(scope.enterBlock(), () -> statements(ctx.statements(), null));
            });
            return () -> new IConsumeFragment.Case(binding, new ICheckedBlockFragment(statements.builder().get()));
        }

        /**
         * Infers the statements of a block of an if or a for. The block has a scope of its own, which inherits the
         * element type of yields of the current scope, since the block runs as part of the block that the statement is
         * in. The statements of the block join the inference of the statement, unless the statement has an inference
         * of its own; they are then typed one by one, in a scope without an inference.
         */
        @Nonnull
        private Supplier<IBlockFragment> block(@Nonnull final FrlIrParser.BlockContext ctx) {
            return block(ctx.statements());
        }

        /**
         * Infers statements that form a block of a statement of control flow, such as the statements of a case of a
         * switch, see {@link #block(FrlIrParser.BlockContext)}.
         */
        @Nonnull
        private Supplier<IBlockFragment> block(@Nonnull final FrlIrParser.StatementsContext ctx) {
            final PendingStatements statements = inScope(blockScope(), () -> statements(ctx, null));
            return () -> new ICheckedBlockFragment(statements.builder().get());
        }

        /**
         * Returns the scope of a block of the statement, or of the scope that declares the variable of a for loop
         * around its body, see {@link #block}.
         */
        @Nonnull
        private Scope blockScope() {
            return hasOwnInference ? scope.enterBlockWithoutInference() : scope.enterBlock();
        }

        @Nonnull
        @Override
        public PendingStatement visitExpressionStatement(@Nonnull final FrlIrParser.ExpressionStatementContext ctx) {
            final Inferred value = infer(ctx.expression(), expectedValue,
                    "the value of a body must be of the result type of its function or closure, or of a "
                            + "subtype of that type");
            return new PendingStatement(() -> value.builder().get(), value.type());
        }
    }

    /**
     * Infers an expression, with one method for each alternative of the {@code expression}, the
     * {@code conditionExpression}, the {@code primaryExpression}, and the {@code literal} rules. The result is an
     * {@link Inferred}: the term of the expression, and a builder for its fragment. If the context requires a type, the
     * visitor unifies the term with it, see {@link #fit}. An operation is a call of the function of its symbolic
     * operator, and its operands are the arguments of that call, see {@link #operation}.
     *
     * <p>Example: the literal {@code 42} gets a new variable {@code vL} whose constraint permits only numeric types. In
     * {@code f(42)} with {@code f(x: bigint)}, the expected type of {@code 42} stands for {@code bigint}. So
     * {@code fit} gives {@code vL := bigint}, and after {@code solve()} the builder makes the literal {@code 42L}.</p>
     */
    private final class ExpressionInferenceVisitor extends FrlIrParserBaseVisitor<Inferred> {
        /**
         * The type that the context of the expression requires, if any. Examples: the type of a parameter, the type
         * stated for a variable, and the result type of a body.
         */
        @Nullable
        private final TypeInference.Term expected;
        /**
         * The message of the exception if the expression cannot have the expected type.
         */
        @Nonnull
        private final String mismatch;

        private ExpressionInferenceVisitor(@Nullable final TypeInference.Term expected,
                                           @Nonnull final String mismatch) {
            this.expected = expected;
            this.mismatch = mismatch;
        }

        @Nonnull
        @Override
        public Inferred visitPostfixExpression(@Nonnull final FrlIrParser.PostfixExpressionContext ctx) {
            return infer(ctx.primaryExpression(), ctx.postfix(), expected, mismatch);
        }

        @Nonnull
        @Override
        public Inferred visitPrefixExpression(@Nonnull final FrlIrParser.PrefixExpressionContext ctx) {
            return prefixOperation(ctx.prefixOperator(), ctx.expression());
        }

        @Nonnull
        @Override
        public Inferred visitMultiplicativeExpression(@Nonnull final FrlIrParser.MultiplicativeExpressionContext ctx) {
            final FrlIrParser.MultiplicativeOperatorContext operator = ctx.multiplicativeOperator();
            return binaryOperation(operator.symbol, operator.typeArguments(), ctx.expression(0), ctx.expression(1));
        }

        @Nonnull
        @Override
        public Inferred visitAdditiveExpression(@Nonnull final FrlIrParser.AdditiveExpressionContext ctx) {
            final FrlIrParser.AdditiveOperatorContext operator = ctx.additiveOperator();
            return binaryOperation(operator.symbol, operator.typeArguments(), ctx.expression(0), ctx.expression(1));
        }

        /**
         * Infers a comparison. ANTLR applies the comparisons from left to right, as it applies the other binary
         * operators, so {@code a < b < c} is a comparison whose left operand is a comparison. The comparisons do not
         * chain, so the visitor rejects that. A comparison in parentheses is a primary expression, so
         * {@code (a < b) == c} is a valid comparison.
         */
        @Nonnull
        @Override
        public Inferred visitComparisonExpression(@Nonnull final FrlIrParser.ComparisonExpressionContext ctx) {
            Preconditions.checkArgument(!(ctx.expression(0) instanceof FrlIrParser.ComparisonExpressionContext),
                    COMPARISON_CHAIN);
            final FrlIrParser.ComparisonOperatorContext operator = ctx.comparisonOperator();
            return binaryOperation(operator.symbol, operator.typeArguments(), ctx.expression(0), ctx.expression(1));
        }

        @Nonnull
        @Override
        public Inferred visitConditionPostfixExpression(
                @Nonnull final FrlIrParser.ConditionPostfixExpressionContext ctx) {
            return infer(ctx.primaryExpression(), ctx.conditionPostfix(), expected, mismatch);
        }

        @Nonnull
        @Override
        public Inferred visitConditionPrefixExpression(
                @Nonnull final FrlIrParser.ConditionPrefixExpressionContext ctx) {
            return prefixOperation(ctx.prefixOperator(), ctx.conditionExpression());
        }

        @Nonnull
        @Override
        public Inferred visitConditionMultiplicativeExpression(
                @Nonnull final FrlIrParser.ConditionMultiplicativeExpressionContext ctx) {
            final FrlIrParser.MultiplicativeOperatorContext operator = ctx.multiplicativeOperator();
            return binaryOperation(operator.symbol, operator.typeArguments(), ctx.conditionExpression(0),
                    ctx.conditionExpression(1));
        }

        @Nonnull
        @Override
        public Inferred visitConditionAdditiveExpression(
                @Nonnull final FrlIrParser.ConditionAdditiveExpressionContext ctx) {
            final FrlIrParser.AdditiveOperatorContext operator = ctx.additiveOperator();
            return binaryOperation(operator.symbol, operator.typeArguments(), ctx.conditionExpression(0),
                    ctx.conditionExpression(1));
        }

        /**
         * Infers a comparison in front of a block, which does not chain either, see
         * {@link #visitComparisonExpression}.
         */
        @Nonnull
        @Override
        public Inferred visitConditionComparisonExpression(
                @Nonnull final FrlIrParser.ConditionComparisonExpressionContext ctx) {
            Preconditions.checkArgument(
                    !(ctx.conditionExpression(0) instanceof FrlIrParser.ConditionComparisonExpressionContext),
                    COMPARISON_CHAIN);
            final FrlIrParser.ComparisonOperatorContext operator = ctx.comparisonOperator();
            return binaryOperation(operator.symbol, operator.typeArguments(), ctx.conditionExpression(0),
                    ctx.conditionExpression(1));
        }

        /**
         * Infers a prefix operation, {@code -x} or {@code !b}: a call of the function of the symbolic operator, with
         * the operand as its argument.
         */
        @Nonnull
        private Inferred prefixOperation(@Nonnull final FrlIrParser.PrefixOperatorContext operator,
                                         @Nonnull final ParseTree operand) {
            return operation(prefixSymbolicOperator(operator), ImmutableList.of(operand), expected, mismatch);
        }

        /**
         * Infers a binary operation, such as {@code a + b}: a call of the function of the symbolic operator, with the
         * two operands as its arguments, in order.
         */
        @Nonnull
        private Inferred binaryOperation(@Nonnull final Token symbol,
                                         @Nullable final FrlIrParser.TypeArgumentsContext typeArguments,
                                         @Nonnull final ParseTree left, @Nonnull final ParseTree right) {
            return operation(new SymbolicOperatorUse(binarySymbolicOperator(symbol), typeArguments),
                    ImmutableList.of(left, right), expected, mismatch);
        }

        @Nonnull
        @Override
        public Inferred visitLiteralExpression(@Nonnull final FrlIrParser.LiteralExpressionContext ctx) {
            return fit(visit(ctx.literal()));
        }

        @Nonnull
        @Override
        public Inferred visitIntegerLiteral(@Nonnull final FrlIrParser.IntegerLiteralContext ctx) {
            final String text = (ctx.MINUS() == null ? "" : "-") + ctx.INTEGER_LITERAL().getText();
            return literal(TypeInference.LiteralKind.INTEGER, type -> numericValue(text, type));
        }

        @Nonnull
        @Override
        public Inferred visitFloatingLiteral(@Nonnull final FrlIrParser.FloatingLiteralContext ctx) {
            final String text = (ctx.MINUS() == null ? "" : "-") + ctx.FLOATING_LITERAL().getText();
            return literal(TypeInference.LiteralKind.FLOATING, type -> numericValue(text, type));
        }

        @Nonnull
        @Override
        public Inferred visitStringLiteral(@Nonnull final FrlIrParser.StringLiteralContext ctx) {
            final String value = stringValue(ctx.STRING_LITERAL().getText());
            return literal(TypeInference.LiteralKind.STRING, type -> value);
        }

        @Nonnull
        @Override
        public Inferred visitTrueLiteral(@Nonnull final FrlIrParser.TrueLiteralContext ctx) {
            return literal(TypeInference.LiteralKind.BOOLEAN, type -> Boolean.TRUE);
        }

        @Nonnull
        @Override
        public Inferred visitFalseLiteral(@Nonnull final FrlIrParser.FalseLiteralContext ctx) {
            return literal(TypeInference.LiteralKind.BOOLEAN, type -> Boolean.FALSE);
        }

        @Nonnull
        @Override
        public Inferred visitNullLiteral(@Nonnull final FrlIrParser.NullLiteralContext ctx) {
            return literal(TypeInference.LiteralKind.NULL, type -> null);
        }

        /**
         * Infers the type of a name. For a function, the method makes a reference with a new variable for each type
         * parameter, see {@code TypeInference.instantiate}; type arguments after the name fix these variables. For an
         * overloaded function, the reference refers to the variant that the inference chooses. For a variable, the
         * method uses the term of the binding of the variable in the scope. The owner of the binding decides how:
         * <ul>
         *     <li>If the binding has no owner, or if the owner is the current inference, the reference uses the term
         *     itself. Later equations of the statement can then still bind the variables in the term.</li>
         *     <li>If the owner is another inference, the term must be resolved, and the reference uses a copy of its
         *     type. So the current inference cannot bind a variable of another inference.</li>
         * </ul>
         * Example: in a function body, {@code let a = 42} and {@code let b = a} have different inferences. So
         * {@code b} gets a copy of the type of {@code a}, which is {@code int}. A function nested in a closure can use
         * a variable of the closure only if the type of the variable is known already.
         */
        @Nonnull
        @Override
        public Inferred visitNameExpression(@Nonnull final FrlIrParser.NameExpressionContext ctx) {
            final TypeInference inference = inference();
            final String name = name(ctx.identifier());
            final Scope.Binding binding = scope.lookupValue(name)
                    .orElseThrow(() -> new IllegalArgumentException(
                            scope.lookupModule(name).isPresent() ? MODULE_NOT_VALUE : "unknown name"));
            if (binding instanceof Scope.VariableBinding variable) {
                Preconditions.checkArgument(ctx.typeArguments() == null, TYPE_ARGUMENTS);
                Preconditions.checkArgument(!scope.isVarOfEnclosingBody(name), VAR_OF_ENCLOSING_BODY);
                if (probe != null && scope.isDeclaredOutside(name, probe.functionScope)) {
                    probe.usesOuterVariable = true;
                }
                final TypeInference.Term type;
                if (variable.owner() == null || variable.owner() == inference) {
                    type = variable.type();
                } else {
                    Preconditions.checkArgument(TypeInference.isResolved(variable.type()),
                            separateCallInferences.contains(inference)
                                    ? SEPARATE_CALL_VALUE
                                    : "a function can use a variable of an enclosing closure or stream block only once "
                                            + "its type is known");
                    type = TypeInference.known(TypeInference.resolve(variable.type()));
                }
                return requireSubtypeOfExpected(
                        new Inferred(type, () -> new IVariableReferenceFragment(name, TypeInference.resolve(type))));
            }
            return requireSubtypeOfExpected(reference(onlyFunction((Scope.FunctionsBinding)binding),
                    optionalTypeArguments(ctx.typeArguments())));
        }

        @Nonnull
        @Override
        public Inferred visitClosureExpression(@Nonnull final FrlIrParser.ClosureExpressionContext ctx) {
            return inferClosure(ctx.closure());
        }

        /**
         * Infers a parenthesized expression as the expression in the parentheses. The parentheses only group, so the
         * context of the parentheses is the context of that expression, and a name in them keeps the labels of its
         * function: {@code (f)(x: 1)} needs the label of {@code f}.
         */
        @Nonnull
        @Override
        public Inferred visitParenthesizedExpression(@Nonnull final FrlIrParser.ParenthesizedExpressionContext ctx) {
            return infer(ctx.expression(), expected, mismatch);
        }

        /**
         * Infers {@code each x}: the current field of the record {@code x} in a copy of the expression of an expansion,
         * see {@link #expandedRecord}, as a field access. In the probe of a template, the fields of a pack are not
         * known, so the field has the dependent type. Outside of an expansion, {@code each} is an error.
         */
        @Nonnull
        @Override
        public Inferred visitPackElementExpression(@Nonnull final FrlIrParser.PackElementExpressionContext ctx) {
            final PackElement element = packElements.get(name(ctx.identifier()));
            Preconditions.checkArgument(element != null, EACH_OUTSIDE_EXPANSION);
            final Inferred record = element.record();
            final IRecordType type = element.type();
            if (record == null || type == null) {
                return requireSubtypeOfExpected(new Inferred(TypeInference.known(TypeInference.DEPENDENT), () -> {
                    throw new IllegalStateException(PROBE_BUILDS_NOTHING);
                }));
            }
            final int ordinal = element.ordinal();
            // the type is known, so the field passes into the inference of a call in the expression too
            return requireSubtypeOfExpected(new Inferred(TypeInference.known(type.fields().get(ordinal).type()),
                    () -> new IFieldAccessFragment(record.builder().get(), ordinal)));
        }

        /**
         * Infers a record constructor with an expansion that has an expression, see {@code recordConstructorField}
         * in the grammar. The expansion unrolls over the fields of the records that the expression names with
         * {@code each}, pair by pair: the expression gets one copy for each position of a field, in which
         * {@code each x} is the field of {@code x} at that position.
         * <ul>
         *     <li>{@code repeat each e} adds the fields of the value of each copy if it is a record, with their names
         *     and their numbers, and otherwise the value as one field, with the name of the field of the first record.
         *     Without {@code each} in {@code e}, it adds the fields of the record that {@code e} gives, once.</li>
         *     <li>{@code repeat e} adds the value of each copy as one field, with the name of the field of the first
         *     record.</li>
         *     <li>{@code repeat each a} adds the fields of the record {@code a}, with their names and their
         *     numbers.</li>
         * </ul>
         * The constructor has a type of its own, which no context gives: the record of all its fields, which must have
         * distinct names and distinct numbers. The other fields of the constructor are inferred without a context too.
         * Each value is computed once, so a constructor that adds the fields of a computed record is a concatenation,
         * see {@link IRecordConcatenationFragment}. In the probe of a template, the fields of a pack are not known, so
         * the visitor infers the expression once, with dependent fields, and the constructor has the dependent type.
         *
         * <p>Example: in a template instance with {@code x: record<a: int, b: record<c: int, d: int>>},
         * {@code #record(repeat each flatten(each x))} gets the copies {@code flatten(x.0)}, an int, which adds the
         * field {@code a}, and {@code flatten(x.1)}, a record, which adds the fields {@code c} and {@code d}.</p>
         */
        @Nonnull
        private Inferred expandedRecord(@Nonnull final FrlIrParser.RecordConstructorContext record) {
            Preconditions.checkArgument(record.recordTypeArguments() == null,
                    "a record constructor with type arguments cannot expand a record");
            final TypeInference inference = inference();
            final List<RecordItem> items = new ArrayList<>();
            boolean isDependent = false;
            for (final FrlIrParser.RecordConstructorFieldContext field : record.recordConstructorField()) {
                final List<RecordItem> fieldItems;
                if (field.spliced != null || field.mapped != null) {
                    fieldItems = field.spliced != null ? expansion(field.spliced, true) : expansion(field.mapped, false);
                } else if (field.packValue != null) {
                    fieldItems = fieldsOfRecord(packValue(field.packValue));
                } else {
                    fieldItems = ImmutableList.of(new RecordItem(infer(field.expression(), null, mismatch),
                            fieldName(field.label), false));
                }
                if (fieldItems == null) {
                    isDependent = true;
                } else {
                    items.addAll(fieldItems);
                }
            }
            if (isDependent) {
                Preconditions.checkState(probe != null, "only the body of a template has records of packs");
                return requireSubtypeOfExpected(new Inferred(TypeInference.known(TypeInference.DEPENDENT), () -> {
                    throw new IllegalStateException(PROBE_BUILDS_NOTHING);
                }));
            }
            final List<TypeInference.Term> fieldTypes = new ArrayList<>();
            final List<Optional<String>> names = new ArrayList<>();
            final List<Optional<Integer>> numbers = new ArrayList<>();
            for (final RecordItem item : items) {
                if (item.addsFields()) {
                    for (final TypeInference.PackField field : inference.packFields(item.value().type())) {
                        fieldTypes.add(field.type());
                        names.add(field.name());
                        numbers.add(field.number());
                    }
                } else {
                    fieldTypes.add(item.value().type());
                    names.add(item.name());
                    numbers.add(Optional.empty());
                }
            }
            final List<String> presentNames = names.stream().flatMap(Optional::stream)
                    .collect(ImmutableList.toImmutableList());
            Preconditions.checkArgument(presentNames.stream().distinct().count() == presentNames.size(),
                    "the fields of a record must have distinct names");
            final List<Integer> presentNumbers = numbers.stream().flatMap(Optional::stream)
                    .collect(ImmutableList.toImmutableList());
            Preconditions.checkArgument(presentNumbers.stream().distinct().count() == presentNumbers.size(),
                    "the fields of a record must have distinct field numbers");
            final TypeInference.Term type = inference.recordConstructor(fieldTypes, names, numbers);
            return requireSubtypeOfExpected(new Inferred(type, () -> {
                if (items.stream().noneMatch(RecordItem::addsFields)) {
                    return new IRecordConstructorFragment(TypeInference.resolve(type).isNullable(), items.stream()
                            .map(item -> new IRecordConstructorFragment.Field(item.value().builder().get(),
                                    item.name(), Optional.empty()))
                            .collect(ImmutableList.toImmutableList()));
                }
                return new IRecordConcatenationFragment(items.stream()
                        .map(item -> item.addsFields()
                                ? IRecordConcatenationFragment.Part.fieldsOf(item.value().builder().get())
                                : IRecordConcatenationFragment.Part.field(item.value().builder().get(), item.name()))
                        .collect(ImmutableList.toImmutableList()));
            }));
        }

        /**
         * Returns the record that {@code repeat each a} names as one item that adds its fields, with their names and
         * their numbers, or {@code null} in the probe of a template, where the fields of a pack are not known. The
         * record must be one with known fields that is not nullable.
         */
        @Nullable
        private List<RecordItem> fieldsOfRecord(@Nonnull final Inferred record) {
            if (TypeInference.isPackRecord(record.type())) {
                return null;
            }
            inference().packFields(record.type());
            return ImmutableList.of(new RecordItem(record, Optional.empty(), true));
        }

        /**
         * Returns the fields that an expansion with an expression adds, see {@link #expandedRecord}, or {@code null}
         * in the probe of a template, where the fields of a pack are not known.
         *
         * @param pattern the expression of the expansion
         * @param addsFields whether the expansion is {@code repeat each e}, which adds the fields of records
         */
        @Nullable
        private List<RecordItem> expansion(@Nonnull final FrlIrParser.ExpressionContext pattern,
                                           final boolean addsFields) {
            final List<FrlIrParser.IdentifierContext> packs = packNames(pattern);
            if (packs.isEmpty()) {
                Preconditions.checkArgument(addsFields, EXPANSION_NEEDS_EACH);
                // the fields of one record that the expression gives
                final Inferred value = infer(pattern, null, mismatch);
                Preconditions.checkArgument(inference().expansionValue(value.type())
                        == TypeInference.ExpansionValue.RECORD, EXPANSION_RECORD);
                return ImmutableList.of(new RecordItem(value, Optional.empty(), true));
            }
            final List<Inferred> records = packs.stream()
                    .map(FrlIrFragmentVisitor.this::packValue)
                    .collect(ImmutableList.toImmutableList());
            if (records.stream().anyMatch(record -> TypeInference.isPackRecord(record.type()))) {
                // the probe of a template: one copy, with dependent fields
                inElements(packs, null, null, 0, () -> infer(pattern, null, mismatch));
                return null;
            }
            Preconditions.checkArgument(records.stream().allMatch(record -> TypeInference.isResolved(record.type())),
                    EXPANSION_RECORD_TYPE);
            final List<IRecordType> types = records.stream()
                    .map(record -> {
                        // the record must be one with known fields that is not nullable
                        inference().packFields(record.type());
                        return (IRecordType)TypeInference.resolve(record.type());
                    })
                    .collect(ImmutableList.toImmutableList());
            final int count = types.get(0).fields().size();
            Preconditions.checkArgument(types.stream().allMatch(type -> type.fields().size() == count),
                    EXPANSION_FIELD_COUNTS);
            final ImmutableList.Builder<RecordItem> items = ImmutableList.builder();
            for (int i = 0; i < count; i++) {
                final Inferred copy = inElements(packs, records, types, i, () -> infer(pattern, null, mismatch));
                final Optional<String> name = types.get(0).fields().get(i).name();
                if (addsFields) {
                    final TypeInference.ExpansionValue kind = inference().expansionValue(copy.type());
                    Preconditions.checkArgument(kind != TypeInference.ExpansionValue.UNKNOWN, EXPANSION_VALUE_TYPE);
                    items.add(kind == TypeInference.ExpansionValue.RECORD
                            ? new RecordItem(copy, Optional.empty(), true)
                            : new RecordItem(copy, name, false));
                } else {
                    items.add(new RecordItem(copy, name, false));
                }
            }
            return items.build();
        }

        /**
         * Infers a copy of the expression of an expansion with the current fields of its records, see
         * {@link #packElements}, and restores the fields of an expansion around it afterwards.
         *
         * @param records the records, or {@code null} in the probe of a template
         * @param types the record types of the records, or {@code null} in the probe of a template
         * @param ordinal the position of the current fields
         */
        @Nonnull
        private Inferred inElements(@Nonnull final List<FrlIrParser.IdentifierContext> packs,
                                    @Nullable final List<Inferred> records, @Nullable final List<IRecordType> types,
                                    final int ordinal, @Nonnull final Supplier<Inferred> copy) {
            final Map<String, PackElement> outer = new HashMap<>();
            for (int i = 0; i < packs.size(); i++) {
                final String pack = name(packs.get(i));
                outer.put(pack, packElements.get(pack));
                packElements.put(pack, new PackElement(records == null ? null : records.get(i),
                        types == null ? null : types.get(i), ordinal));
            }
            try {
                return copy.get();
            } finally {
                outer.forEach((pack, element) -> {
                    if (element == null) {
                        packElements.remove(pack);
                    } else {
                        packElements.put(pack, element);
                    }
                });
            }
        }

        /**
         * Infers the type of a record constructor: the short form, {@code (id: 1, name: "a")}, or the long form,
         * {@code #record(id: 1, name: "a")}. Both forms give the same fragment. Only the long form can have no fields
         * or one field without a name, and only the long form takes type arguments, which state the fields:
         * {@code #record<id(1): bigint>(id: 5)}.
         * <ul>
         *     <li>Without type arguments, each field gets a new variable for its type, and the label of the field, if
         *     it has one, as its name.</li>
         *     <li>With type arguments, each field has the type, the name, and the number that they state. The labels
         *     follow the rule of a call: a value has the name of its field as its label, and no label if the field has
         *     none.</li>
         * </ul>
         * The type of the constructor is the term of a record constructor over these fields, which can still become
         * nullable, see {@code TypeInference.recordConstructor}. The method unifies this type with the expected type
         * before it infers the values. So the context gives each value its type, as the type of a parameter does to an
         * argument, and the context decides whether the record is nullable.
         *
         * <p>Example: in {@code let k: record<bigint, string?> = (10, null)}, the fields get {@code vA} and {@code vB},
         * and the constructor gets {@code vK}, which stands for {@code record<vA, vB>}, nullable or not. The expected
         * type gives {@code vK := record<bigint, string?>}, so {@code vA := bigint} and {@code vB := string?}. Then
         * {@code 10} becomes a bigint, and {@code null} a nullable string.</p>
         */
        @Nonnull
        @Override
        public Inferred visitRecordExpression(@Nonnull final FrlIrParser.RecordExpressionContext ctx) {
            final TypeInference inference = inference();
            final FrlIrParser.RecordConstructorContext record = ctx.recordConstructor();
            if (record.recordConstructorField().stream().anyMatch(field -> field.spliced != null
                    || field.mapped != null)) {
                return expandedRecord(record);
            }
            // with type arguments, a value that does not fit is wrong with respect to them, not to the context
            final String valueMismatch =
                    record.recordTypeArguments() == null ? mismatch : RECORD_CONSTRUCTOR_VALUE_MISMATCH;
            final List<Optional<String>> labels;
            final List<Optional<Integer>> numbers;
            final List<Function<TypeInference.Term, Inferred>> values;
            if (record.label != null) {
                // the short form of a record of one field, which has a label
                labels = ImmutableList.of(fieldName(record.label));
                numbers = ImmutableList.of(Optional.empty());
                values = ImmutableList.of(valueType -> infer(record.expression(), valueType, mismatch));
            } else {
                // the short form of two fields or more, or the long form of any number of fields
                final ImmutableList.Builder<Optional<String>> fieldLabels = ImmutableList.builder();
                final ImmutableList.Builder<Optional<Integer>> fieldNumbers = ImmutableList.builder();
                final ImmutableList.Builder<Function<TypeInference.Term, Inferred>> fieldValues =
                        ImmutableList.builder();
                for (final FrlIrParser.RecordConstructorFieldContext field : record.recordConstructorField()) {
                    if (field.packValue == null) {
                        fieldLabels.add(fieldName(field.label));
                        fieldNumbers.add(Optional.empty());
                        fieldValues.add(valueType -> infer(field.expression(), valueType, valueMismatch));
                        continue;
                    }
                    Preconditions.checkArgument(record.recordTypeArguments() == null,
                            "a record constructor with type arguments cannot expand a record");
                    final Inferred packed = packValue(field.packValue);
                    if (TypeInference.isPackRecord(packed.type())) {
                        // at the definition of a template, the fields of a pack are not known; the other values are
                        // still checked, and the record has the dependent type, see Probe
                        Preconditions.checkState(probe != null, "only the body of a template has records of packs");
                        record.recordConstructorField()
                                .stream()
                                .filter(other -> other.packValue == null)
                                .forEach(other -> infer(other.expression(), inference.unknown(), mismatch));
                        return new Inferred(TypeInference.known(TypeInference.DEPENDENT), () -> {
                            throw new IllegalStateException(PROBE_BUILDS_NOTHING);
                        });
                    }
                    // the fields of the record, with their names and their numbers, each as a field access
                    final List<TypeInference.PackField> fields = inference.packFields(packed.type());
                    for (int i = 0; i < fields.size(); i++) {
                        final int ordinal = i;
                        final TypeInference.PackField packField = fields.get(i);
                        fieldLabels.add(packField.name());
                        fieldNumbers.add(packField.number());
                        fieldValues.add(valueType -> {
                            inference.requireSubtype(packField.type(), valueType, mismatch);
                            return new Inferred(packField.type(),
                                    () -> new IFieldAccessFragment(packed.builder().get(), ordinal));
                        });
                    }
                }
                labels = fieldLabels.build();
                numbers = fieldNumbers.build();
                values = fieldValues.build();
            }
            final List<String> presentLabels =
                    labels.stream().flatMap(Optional::stream).collect(ImmutableList.toImmutableList());
            Preconditions.checkArgument(presentLabels.stream().distinct().count() == presentLabels.size(),
                    "the fields of a record must have distinct names");
            // only the fields that repeat each a adds have numbers, since type arguments exclude an expansion
            final List<Integer> presentNumbers =
                    numbers.stream().flatMap(Optional::stream).collect(ImmutableList.toImmutableList());
            Preconditions.checkArgument(presentNumbers.stream().distinct().count() == presentNumbers.size(),
                    "the fields of a record must have distinct field numbers");
            final IRecordType stated = record.recordTypeArguments() == null
                    ? null
                    : recordType(record.recordTypeArguments());
            final ImmutableList<TypeInference.Term> fieldTypes;
            final TypeInference.Term type;
            if (stated == null) {
                fieldTypes = values.stream()
                        .map(value -> inference.unknown())
                        .collect(ImmutableList.toImmutableList());
                type = inference.recordConstructor(fieldTypes, labels, numbers);
            } else {
                // the type arguments are the fields, and a value has the label of its field, as an argument has the
                // label of its parameter
                Preconditions.checkArgument(stated.fields().size() == values.size(), RECORD_CONSTRUCTOR_VALUES);
                for (int i = 0; i < values.size(); i++) {
                    Preconditions.checkArgument(labels.get(i).equals(stated.fields().get(i).name()),
                            RECORD_CONSTRUCTOR_LABELS);
                }
                fieldTypes = stated.fields()
                        .stream()
                        .map(field -> TypeInference.known(field.type()))
                        .collect(ImmutableList.toImmutableList());
                type = inference.recordConstructor(stated);
            }
            if (expected != null) {
                inference.unify(type, expected, mismatch);
            }
            final ImmutableList.Builder<Inferred> inferredValues = ImmutableList.builder();
            for (int i = 0; i < values.size(); i++) {
                inferredValues.add(values.get(i).apply(fieldTypes.get(i)));
            }
            final ImmutableList<Inferred> builtValues = inferredValues.build();
            return new Inferred(type, () -> {
                final ImmutableList.Builder<IRecordConstructorFragment.Field> fields = ImmutableList.builder();
                for (int i = 0; i < builtValues.size(); i++) {
                    fields.add(new IRecordConstructorFragment.Field(builtValues.get(i).builder().get(), labels.get(i),
                            stated == null ? numbers.get(i) : stated.fields().get(i).number()));
                }
                // the record has the type of its context, and the values can be of subtypes of the types of the fields
                return new IRecordConstructorFragment((IRecordType)TypeInference.resolve(type), fields.build());
            });
        }

        /**
         * Infers the type of an array constructor, {@code [1, 2]}. The elements have one type, a new variable, which is
         * the element type of the array. As for a record constructor, the context comes first: it gives the elements
         * their type, and it can make the array nullable, see {@code TypeInference.arrayConstructor}. Without a
         * context, the elements agree on a type, and the empty array, {@code []}, has no element type, so it needs a
         * context.
         */
        @Nonnull
        @Override
        public Inferred visitArrayExpression(@Nonnull final FrlIrParser.ArrayExpressionContext ctx) {
            final TypeInference inference = inference();
            final TypeInference.Term elementType = inference.unknown();
            final TypeInference.Term type = inference.arrayConstructor(elementType);
            if (expected != null) {
                inference.unify(type, expected, mismatch);
            }
            final ImmutableList.Builder<Inferred> inferredElements = ImmutableList.builder();
            for (final FrlIrParser.ExpressionContext element : ctx.arrayConstructor().expression()) {
                inferredElements.add(infer(element, elementType, ARRAY_ELEMENT_MISMATCH));
            }
            final ImmutableList<Inferred> builtElements = inferredElements.build();
            // the structure of the variable of an array constructor makes its type an array type
            return new Inferred(type, () -> new IArrayConstructorFragment((IArrayType)TypeInference.resolve(type),
                    builtElements.stream()
                            .map(element -> element.builder().get())
                            .collect(ImmutableList.toImmutableList())));
        }

        /**
         * Infers a token for one member of a union, {@code #tag<U>(.X)} or {@code #tag<U, T>()}, or without type
         * arguments, {@code #tag(.X)}, with the union from the context, see {@code tagConstructor} in the grammar. A
         * token has no subtypes, so its type must be the type that the context requires.
         */
        @Nonnull
        @Override
        public Inferred visitTagExpression(@Nonnull final FrlIrParser.TagExpressionContext ctx) {
            final FrlIrParser.TagConstructorContext tag = ctx.tagConstructor();
            final ImmutableList<String> names = tag.nameAfterDot() == null
                    ? ImmutableList.of()
                    : ImmutableList.of(name(tag.nameAfterDot()));
            return fit(token(tag.typeArguments(), names, false));
        }

        /**
         * Infers a token for several members of a union, {@code #tags<U>(.X, .Y)} or {@code #tags<U, S>()}, or
         * without type arguments, {@code #tags(.X, .Y)}, see {@code tagConstructor} in the grammar.
         */
        @Nonnull
        @Override
        public Inferred visitTagsExpression(@Nonnull final FrlIrParser.TagsExpressionContext ctx) {
            final FrlIrParser.TagsConstructorContext tags = ctx.tagsConstructor();
            final ImmutableList<String> names = tags.nameAfterDot()
                    .stream()
                    .map(FrlIrFragmentVisitor::name)
                    .collect(ImmutableList.toImmutableList());
            return fit(token(tags.typeArguments(), names, true));
        }

        /**
         * Infers a union value, {@code #union<U>(.X, v)} or {@code #union<U, T>(v)}: the value has the member type of
         * the tag as its context, and the union value, which is not nullable, can be of a subtype of the type that the
         * context requires, see {@code unionConstructor} in the grammar.
         */
        @Nonnull
        @Override
        public Inferred visitUnionExpression(@Nonnull final FrlIrParser.UnionExpressionContext ctx) {
            final FrlIrParser.UnionConstructorContext union = ctx.unionConstructor();
            final ImmutableList<String> names = union.nameAfterDot() == null
                    ? ImmutableList.of()
                    : ImmutableList.of(name(union.nameAfterDot()));
            final Inferred token = token(union.typeArguments(), names, false);
            final ITagType tokenType = (ITagType)TypeInference.resolve(token.type());
            final Inferred value = infer(union.expression(), TypeInference.known(tokenType.member()),
                    UNION_VALUE_MISMATCH);
            final IType type = tokenType.union().withNullability(false);
            return requireSubtypeOfExpected(new Inferred(TypeInference.known(type),
                    () -> new IUnionConstructorFragment(token.builder().get(), value.builder().get())));
        }

        @Nonnull
        @Override
        public Inferred visitAsExpression(@Nonnull final FrlIrParser.AsExpressionContext ctx) {
            return narrowing(ctx.expression(), ctx.type(), null, null, ImmutableList.of());
        }

        @Nonnull
        @Override
        public Inferred visitByExpression(@Nonnull final FrlIrParser.ByExpressionContext ctx) {
            if (ctx.narrowingTarget() instanceof FrlIrParser.TagNarrowingTargetContext tag) {
                return narrowing(ctx.expression(), null, name(tag.nameAfterDot()), null, ImmutableList.of());
            }
            final FrlIrParser.TokenNarrowingTargetContext token =
                    (FrlIrParser.TokenNarrowingTargetContext)ctx.narrowingTarget();
            return narrowing(ctx.expression(), null, null, token.primaryExpression(), token.postfix());
        }

        @Nonnull
        @Override
        public Inferred visitConditionAsExpression(@Nonnull final FrlIrParser.ConditionAsExpressionContext ctx) {
            return narrowing(ctx.conditionExpression(), ctx.type(), null, null, ImmutableList.of());
        }

        @Nonnull
        @Override
        public Inferred visitConditionByExpression(@Nonnull final FrlIrParser.ConditionByExpressionContext ctx) {
            if (ctx.conditionNarrowingTarget() instanceof FrlIrParser.ConditionTagNarrowingTargetContext tag) {
                return narrowing(ctx.conditionExpression(), null, name(tag.nameAfterDot()), null, ImmutableList.of());
            }
            final FrlIrParser.ConditionTokenNarrowingTargetContext token =
                    (FrlIrParser.ConditionTokenNarrowingTargetContext)ctx.conditionNarrowingTarget();
            return narrowing(ctx.conditionExpression(), null, null, token.primaryExpression(),
                    token.conditionPostfix());
        }

        /**
         * Infers a narrowing of a union value: by a member type of a regular union, {@code u as T}, by a tag of a
         * tagged union, {@code u by .X}, or by a token, {@code u by m}. The first two forms need the union of the value
         * where the narrowing is written, and the checker reads them as the narrowing by the token of that member. The
         * value is of the union of the token, or of its nullable version, and the narrowing has the member type of the
         * token made nullable, see {@code unionConstructor} in the grammar.
         *
         * @param valueCtx the union value, an expression or an expression in front of a block
         * @param asType the member type of {@code u as T}, or {@code null}
         * @param tagName the name of the tag of {@code u by .X}, or {@code null}
         * @param tokenPrimary the primary expression of the token of {@code u by m}, or {@code null}
         * @param tokenPostfixes the postfixes of that token
         */
        @Nonnull
        private Inferred narrowing(@Nonnull final ParseTree valueCtx, @Nullable final FrlIrParser.TypeContext asType,
                                   @Nullable final String tagName,
                                   @Nullable final FrlIrParser.PrimaryExpressionContext tokenPrimary,
                                   @Nonnull final List<? extends ParseTree> tokenPostfixes) {
            final TypeInference inference = inference();
            final Inferred value = new ExpressionInferenceVisitor(null, NARROWING_VALUE).visit(valueCtx);
            final Inferred token;
            if (tokenPrimary != null) {
                token = infer(tokenPrimary, tokenPostfixes, null, NARROWING_TOKEN);
            } else {
                final IUnionType union = TypeInference.unionOf(value.type())
                        .orElseThrow(() -> new IllegalArgumentException(NARROWING_UNION_UNKNOWN));
                final ITagType tokenType;
                final IEnumType.Value tag;
                if (asType != null) {
                    Preconditions.checkArgument(union.isRegular(), AS_NEEDS_REGULAR_UNION);
                    tokenType = new ITagType(union, type(asType));
                    tag = null;
                } else {
                    Preconditions.checkArgument(!union.isRegular(), BY_TAG_NEEDS_TAGGED_UNION);
                    final IType member = TypeInference.tagMember(union, ImmutableList.of(Objects.requireNonNull(tagName)),
                            false).orElseThrow(() -> new IllegalArgumentException(TAG_OF_UNION));
                    tokenType = new ITagType(union, member);
                    tag = tagValue(union, tagName);
                }
                token = new Inferred(TypeInference.known(tokenType), () -> new ITagConstructorFragment(tokenType, tag));
            }
            final List<TypeInference.Term> parts = TypeInference.tokenParts(token.type())
                    .orElseThrow(() -> new IllegalArgumentException(NARROWING_TOKEN));
            // the value is of the union or of its nullable version: the two types made nullable are equal, which
            // leaves the nullability of the value as it is; a subtype requirement of the nullable union would make an
            // open nullability of the value nullable, since that gives no nullability difference
            inference.unify(TypeInference.nullable(value.type()), TypeInference.nullable(parts.get(0)),
                    NARROWING_VALUE);
            return requireSubtypeOfExpected(new Inferred(TypeInference.nullable(parts.get(1)),
                    () -> new INarrowingFragment(value.builder().get(), token.builder().get())));
        }

        /**
         * Infers the type of a meta constructor, {@code #meta<int>()}: the meta type of its type argument. As for a
         * generic function, the type argument is optional, and without it the type comes from the context, as in
         * {@code let m: meta<int> = #meta()}. The type argument can be a type parameter of an enclosing function,
         * since the runtime specializes a function before it runs it.
         */
        @Nonnull
        @Override
        public Inferred visitMetaExpression(@Nonnull final FrlIrParser.MetaExpressionContext ctx) {
            final FrlIrParser.MetaConstructorContext meta = ctx.metaConstructor();
            final TypeInference.Term typeArgument;
            if (meta.typeArguments() == null) {
                typeArgument = inference().unknown();
            } else {
                final List<IType> typeArguments = typeArguments(meta.typeArguments());
                Preconditions.checkArgument(typeArguments.size() == 1, "#meta takes one type argument");
                typeArgument = TypeInference.known(typeArguments.get(0));
            }
            return fit(new Inferred(inference().meta(typeArgument),
                    () -> new IMetaConstructorFragment(TypeInference.resolve(typeArgument))));
        }

        /**
         * Infers the type of a nullable conversion, {@code #nullable(x)}: the type of {@code x} made nullable. The
         * context gives the value its type without the nullability, so in {@code let y: int? = #nullable(5)}, the
         * literal is an {@code int}, and a context of a type that is not nullable fails. The fragment checks that the
         * type of the value is not nullable already and that it can be nullable.
         */
        @Nonnull
        @Override
        public Inferred visitNullableExpression(@Nonnull final FrlIrParser.NullableExpressionContext ctx) {
            final TypeInference inference = inference();
            final TypeInference.Term valueType = inference.unknown();
            final TypeInference.Term type = TypeInference.nullable(valueType);
            if (expected != null) {
                inference.unify(type, expected, mismatch);
            }
            final Inferred value = infer(ctx.nullableConstructor().expression(), valueType, NULLABLE_VALUE);
            return new Inferred(type, () -> new INullableFragment(value.builder().get()));
        }

        /**
         * Infers the type of an enum value, {@code .RED}: the enum type that the context requires. Enum types have no
         * names, so the value alone does not tell its type. The type must be known at this point, as the type of a
         * record must be known at a field access, and a nullable context makes the value nullable.
         *
         * <p>Example: in {@code pair(a: c, b: .RED)} with {@code pair<T>(a: T, b: T)}, the argument {@code c} gives
         * {@code vT} its enum type before the visitor reaches {@code .RED}, so {@code .RED} has a known context. In
         * {@code pair(a: .RED, b: c)}, {@code vT} is still open at {@code .RED}, and the method fails.</p>
         */
        @Nonnull
        @Override
        public Inferred visitEnumLiteral(@Nonnull final FrlIrParser.EnumLiteralContext ctx) {
            Preconditions.checkArgument(expected != null && TypeInference.hasShape(expected),
                    "the enum type of an enum value must be known where the value is written");
            final IEnumType enumType = TypeInference.enumShape(expected);
            if (enumType == null) {
                throw new IllegalArgumentException("an enum value needs an enum type as its context");
            }
            final String name = name(ctx.nameAfterDot());
            final IEnumType.Value value = enumValue(enumType, name);
            // the value takes the type of its context, also its nullability
            final TypeInference.Term type = inference().enumValue(enumType);
            inference().unify(type, expected, mismatch);
            return new Inferred(type, () -> new ILiteralFragment(value, TypeInference.resolve(type)));
        }

        /**
         * Infers the type of a stream block, {@code stream { … }}, a stream of a new inference variable. The stream
         * type is unified with the expected type before the block is inferred, so that the context determines the
         * element type and every yield has it as the context of its value; without a context, the yielded values
         * determine it. The scope of the block inherits the inference of the statement that the stream block is in, so
         * the statements of the block join it, as those of a closure do. The block has no value, so a single expression
         * in it has no context, and its scope has no target of returns, since a yield break ends a stream block.
         */
        @Nonnull
        @Override
        public Inferred visitStreamExpression(@Nonnull final FrlIrParser.StreamExpressionContext ctx) {
            final TypeInference inference = inference();
            final TypeInference.Term elementType = inference.unknown();
            final TypeInference.Term type = inference.stream(elementType);
            if (expected != null) {
                inference.unify(type, expected, mismatch);
            }
            final PendingStatements block = inScope(scope.enterStream(elementType),
                    () -> statements(ctx.streamBlock().block().statements(), null));
            return new Inferred(type, () -> new IStreamBlockFragment(TypeInference.resolve(elementType),
                    new ICheckedBlockFragment(block.builder().get())));
        }

        /**
         * Infers the type of a closure, also of a trailing closure. A parameter or a result without a stated type gets
         * a new variable. The method unifies the function type of the closure with the expected type before it
         * infers the body. So the context fixes the types that the closure leaves out, and the body can use them. The
         * closure then needs no {@link #fit}. The scope of the closure uses the inference of the statement that the
         * closure is in, so the statements of the body use it too. The scope has no element type of yields, because a
         * closure cannot yield, and a return in the body leaves the closure. If neither the closure nor the context
         * states the result type, the type of the single expression of the body, or the type of the value of each
         * return, must be a subtype of the result type, and the result type is {@code void} if the body has neither.
         *
         * <p>Example: the closure {@code { x in h(x) }} with the expected type {@code (vT) -> vU} gets the term
         * {@code (vX) -> vC}. The method unifies the two, which gives {@code vX := vT} and {@code vC := vU}. Then the
         * body {@code h(x)} with {@code h(y: bigint) -> string} gives {@code vT := bigint} and
         * {@code vU := string}.</p>
         */
        @Nonnull
        private Inferred inferClosure(@Nonnull final FrlIrParser.ClosureContext closure) {
            final TypeInference inference = inference();
            return inScope(scope.enterClosure(), () -> {
                final FrlIrParser.ClosureSignatureContext signature = closure.closureSignature();
                final ImmutableList<ClosureParameter> parameters = signature == null
                        ? ImmutableList.of()
                        : new ClosureParameterInferenceVisitor().visit(signature.closureParameterClause());
                final IType statedResultType = signature == null || signature.type() == null
                        ? null
                        : type(signature.type());
                final TypeInference.Term resultType = statedResultType == null
                        ? inference.unknown()
                        : TypeInference.known(statedResultType);
                final TypeInference.Term type = inference.closure(parameters.stream()
                        .map(ClosureParameter::type)
                        .collect(ImmutableList.toImmutableList()), resultType);
                if (expected != null) {
                    inference.unify(type, expected, mismatch);
                }
                parameters.forEach(parameter -> scope.declareVariable(parameter.name(), parameter.type()));
                final boolean discardsValue = statedResultType != null && statedResultType.isVoid();
                final Scope.ReturnTarget target = new Scope.ReturnTarget(resultType);
                final PendingStatements body = inScope(scope.enterBody(target),
                        () -> statements(closure.statements(), discardsValue ? null : resultType));
                if (statedResultType == null && body.valueType() == null && !target.returnsValue()) {
                    // a body that is not a single expression and returns no value returns void, as in Swift
                    inference.unify(resultType, TypeInference.known(voidType()),
                            "a body of a closure that is not a single expression gives its value with a return");
                }
                return new Inferred(type, () -> new IClosureFragment(parameters.stream()
                        .map(parameter -> new IClosureFragment.Parameter(parameter.name(),
                                TypeInference.resolve(parameter.type())))
                        .collect(ImmutableList.toImmutableList()), TypeInference.resolve(resultType),
                        new ICheckedBlockFragment(body.builder().get())));
            });
        }

        /**
         * Requires the type of an expression to be the expected type, if there is one: an equation, for a literal and
         * a meta constructor, which take the type of their context.
         */
        @Nonnull
        private Inferred fit(@Nonnull final Inferred inferred) {
            if (expected != null) {
                inference().unify(inferred.type(), expected, mismatch);
            }
            return inferred;
        }

        /**
         * Requires the type of an expression with a type of its own to be a subtype of the expected type, if there is
         * one.
         */
        @Nonnull
        private Inferred requireSubtypeOfExpected(@Nonnull final Inferred inferred) {
            if (expected != null) {
                inference().requireSubtype(inferred.type(), expected, mismatch);
            }
            return inferred;
        }
    }

    /**
     * Infers a postfix of an expression, with one method for each alternative of the {@code postfix} and the
     * {@code conditionPostfix} rules. A postfix is one of three things:
     * <ul>
     *     <li>a call of the expression before it;</li>
     *     <li>a dot call of a function with the expression before it as the first argument;</li>
     *     <li>a field access of the record before it, by name or by ordinal.</li>
     * </ul>
     * A trailing closure is the last argument of a call, except in the expression in front of a block. Each call goes
     * through {@link FrlIrFragmentVisitor#inferCall}, so each argument has the type of its parameter as its expected
     * type.
     *
     * <p>Example: in {@code xs.map { x in x }} with {@code map<T, U>(xs: [T], f: (T) -> U) -> [U]} and
     * {@code xs: [int]}, the dot call unifies the type of {@code xs} with the first parameter, which gives
     * {@code vT := int}. The closure then has an expected type that stands for {@code (int) -> vU}. So its parameter
     * {@code x} is an int, and its body gives {@code vU := int}.</p>
     */
    private final class PostfixInferenceVisitor extends FrlIrParserBaseVisitor<Inferred> {
        /**
         * The expression that the postfix applies to.
         */
        @Nonnull
        private final Inferred before;
        /**
         * The type that the context of the postfix requires, if any.
         */
        @Nullable
        private final TypeInference.Term expected;
        /**
         * The message of the exception if the postfix cannot have the expected type.
         */
        @Nonnull
        private final String mismatch;

        private PostfixInferenceVisitor(@Nonnull final Inferred before, @Nullable final TypeInference.Term expected,
                                        @Nonnull final String mismatch) {
            this.before = before;
            this.expected = expected;
            this.mismatch = mismatch;
        }

        @Nonnull
        @Override
        public Inferred visitCallPostfix(@Nonnull final FrlIrParser.CallPostfixContext ctx) {
            return call(callArguments(ctx.callArguments()));
        }

        @Nonnull
        @Override
        public Inferred visitSubscriptPostfix(@Nonnull final FrlIrParser.SubscriptPostfixContext ctx) {
            return subscript(ctx.expression());
        }

        @Nonnull
        @Override
        public Inferred visitDotCallPostfix(@Nonnull final FrlIrParser.DotCallPostfixContext ctx) {
            return dotCall(ctx.nameAfterDot(), ctx.typeArguments(), callArguments(ctx.callArguments()));
        }

        @Nonnull
        @Override
        public Inferred visitFieldPostfix(@Nonnull final FrlIrParser.FieldPostfixContext ctx) {
            return fieldByName(ctx.nameAfterDot());
        }

        @Nonnull
        @Override
        public Inferred visitOrdinalPostfix(@Nonnull final FrlIrParser.OrdinalPostfixContext ctx) {
            return fieldAccess(before, ordinal(ctx.INTEGER_LITERAL().getText()), expected);
        }

        @Nonnull
        @Override
        public Inferred visitOrdinalPairPostfix(@Nonnull final FrlIrParser.OrdinalPairPostfixContext ctx) {
            return fieldsByOrdinals(ctx.FLOATING_LITERAL().getText());
        }

        @Nonnull
        @Override
        public Inferred visitNullableFieldPostfix(@Nonnull final FrlIrParser.NullableFieldPostfixContext ctx) {
            return nullableFieldByName(ctx.nameAfterDot());
        }

        @Nonnull
        @Override
        public Inferred visitNullableOrdinalPostfix(@Nonnull final FrlIrParser.NullableOrdinalPostfixContext ctx) {
            return nullableFieldAccess(ordinal(ctx.INTEGER_LITERAL().getText()));
        }

        @Nonnull
        @Override
        public Inferred visitNullableOrdinalPairPostfix(
                @Nonnull final FrlIrParser.NullableOrdinalPairPostfixContext ctx) {
            throw new IllegalArgumentException(NULLABLE_ORDINAL_PAIR);
        }

        @Nonnull
        @Override
        public Inferred visitConditionCallPostfix(@Nonnull final FrlIrParser.ConditionCallPostfixContext ctx) {
            return call(callArguments(ctx.arguments()));
        }

        @Nonnull
        @Override
        public Inferred visitConditionSubscriptPostfix(
                @Nonnull final FrlIrParser.ConditionSubscriptPostfixContext ctx) {
            return subscript(ctx.expression());
        }

        @Nonnull
        @Override
        public Inferred visitConditionDotCallPostfix(@Nonnull final FrlIrParser.ConditionDotCallPostfixContext ctx) {
            return dotCall(ctx.nameAfterDot(), ctx.typeArguments(), callArguments(ctx.arguments()));
        }

        @Nonnull
        @Override
        public Inferred visitConditionFieldPostfix(@Nonnull final FrlIrParser.ConditionFieldPostfixContext ctx) {
            return fieldByName(ctx.nameAfterDot());
        }

        @Nonnull
        @Override
        public Inferred visitConditionOrdinalPostfix(@Nonnull final FrlIrParser.ConditionOrdinalPostfixContext ctx) {
            return fieldAccess(before, ordinal(ctx.INTEGER_LITERAL().getText()), expected);
        }

        @Nonnull
        @Override
        public Inferred visitConditionOrdinalPairPostfix(
                @Nonnull final FrlIrParser.ConditionOrdinalPairPostfixContext ctx) {
            return fieldsByOrdinals(ctx.FLOATING_LITERAL().getText());
        }

        @Nonnull
        @Override
        public Inferred visitConditionNullableFieldPostfix(
                @Nonnull final FrlIrParser.ConditionNullableFieldPostfixContext ctx) {
            return nullableFieldByName(ctx.nameAfterDot());
        }

        @Nonnull
        @Override
        public Inferred visitConditionNullableOrdinalPostfix(
                @Nonnull final FrlIrParser.ConditionNullableOrdinalPostfixContext ctx) {
            return nullableFieldAccess(ordinal(ctx.INTEGER_LITERAL().getText()));
        }

        @Nonnull
        @Override
        public Inferred visitConditionNullableOrdinalPairPostfix(
                @Nonnull final FrlIrParser.ConditionNullableOrdinalPairPostfixContext ctx) {
            throw new IllegalArgumentException(NULLABLE_ORDINAL_PAIR);
        }

        /**
         * Infers a field access by name, {@code x.name}. The name gives the ordinal of the field in the record type of
         * {@code x}, and the fragment holds only that ordinal.
         */
        @Nonnull
        private Inferred fieldByName(@Nonnull final FrlIrParser.NameAfterDotContext name) {
            return fieldAccess(before, inference().fieldOrdinal(before.type(), name(name)), expected);
        }

        /**
         * Infers two field accesses by ordinal that the lexer reads as one floating-point literal: {@code x.0.1} is
         * the field at ordinal 1 of the field at ordinal 0. Only a literal of two whole numbers with a point between
         * them is such a pair; a literal with an exponent is not.
         */
        @Nonnull
        private Inferred fieldsByOrdinals(@Nonnull final String text) {
            Preconditions.checkArgument(ORDINAL_PAIR.matcher(text).matches(), TypeInference.NO_SUCH_FIELD);
            final int point = text.indexOf('.');
            final Inferred first = fieldAccess(before, ordinal(text.substring(0, point)), null);
            return fieldAccess(first, ordinal(text.substring(point + 1)), expected);
        }

        /**
         * Infers an access to the field at an ordinal of a record. The type of the access is the term of the type of
         * the field, which the record type of the record gives, see {@code TypeInference.fieldType}. If the context
         * requires a type, the access must have it.
         *
         * @param record the record whose field the access reads
         * @param ordinal the position of the field in the record type
         * @param expectedType the type that the context of the access requires, or {@code null} if it requires none
         */
        @Nonnull
        private Inferred fieldAccess(@Nonnull final Inferred record, final int ordinal,
                                     @Nullable final TypeInference.Term expectedType) {
            final TypeInference.Term type = inference().fieldType(record.type(), ordinal);
            if (expectedType != null) {
                inference().requireSubtype(type, expectedType, mismatch);
            }
            return new Inferred(type, () -> new IFieldAccessFragment(record.builder().get(), ordinal));
        }

        /**
         * Infers a subscript, {@code xs[i]}: the element of the array before the postfix at the position that the index
         * gives. The array is an array that is not nullable, whose element type is the type of the subscript, so an
         * array whose type is not known yet becomes an array, as the array of a for loop does. The index is an
         * {@code int}, which is its context, so a literal index is an int. If the context of the subscript requires a
         * type, the element type must be it, which gives the elements of an array constructor their type, as in
         * {@code let x: bigint = [1, 2][0]}.
         */
        @Nonnull
        private Inferred subscript(@Nonnull final FrlIrParser.ExpressionContext index) {
            final TypeInference.Term elementType = inference().unknown();
            inference().unify(before.type(), inference().array(elementType), SUBSCRIPT_ARRAY);
            final Inferred inferredIndex = infer(index,
                    TypeInference.known(new IPrimitiveType(IPrimitiveType.Kind.INT, false)), SUBSCRIPT_INDEX);
            if (expected != null) {
                inference().requireSubtype(elementType, expected, mismatch);
            }
            return new Inferred(elementType,
                    () -> new ISubscriptFragment(before.builder().get(), inferredIndex.builder().get()));
        }

        /**
         * Infers a nullable field access by name, {@code x?.name}, which reads the field of the name of the nullable
         * record {@code x}, see {@link #nullableFieldAccess}.
         */
        @Nonnull
        private Inferred nullableFieldByName(@Nonnull final FrlIrParser.NameAfterDotContext name) {
            return nullableFieldAccess(inference().nullableFieldOrdinal(before.type(), name(name)));
        }

        /**
         * Infers a nullable field access, {@code x?.0}: the field at an ordinal of the nullable record before the
         * postfix, or null if the record is null. The type of the access is the term of the type of the field made
         * nullable, see {@code TypeInference.nullableFieldType}. If the context requires a type, the access must have
         * it.
         */
        @Nonnull
        private Inferred nullableFieldAccess(final int ordinal) {
            final TypeInference.Term type = inference().nullableFieldType(before.type(), ordinal);
            if (expected != null) {
                inference().requireSubtype(type, expected, mismatch);
            }
            return new Inferred(type, () -> new INullableFieldAccessFragment(before.builder().get(), ordinal));
        }

        /**
         * Infers a call of the expression before the postfix. If that expression names a declared function, also an
         * overloaded one, the arguments have the labels of its parameters. Otherwise, the callee is a function value,
         * and the arguments have no labels.
         */
        @Nonnull
        private Inferred call(@Nonnull final List<CallArgument> arguments) {
            checkLabels(before.parameters(), arguments);
            return inferCall(before, arguments, expected, mismatch);
        }

        /**
         * Infers a dot call, {@code x.f(1)}, which calls the function {@code f} with {@code x} as its first argument. The
         * name is looked up among the functions only, so that a variable of the name does not hide the function.
         * {@code x} is inferred before the function is known, so its type gets no context from the function's first
         * parameter until it is unified with that parameter. The first argument has no label, so the first parameter
         * must have none, see {@link #DOT_CALL_LABEL}. The other arguments have the labels of the other parameters.
         *
         * @param typeArguments the type arguments after the name of the function, or {@code null} if there are none
         * @param arguments the arguments after the first one, in order
         */
        @Nonnull
        private Inferred dotCall(@Nonnull final FrlIrParser.NameAfterDotContext function,
                                 @Nullable final FrlIrParser.TypeArgumentsContext typeArguments,
                                 @Nonnull final List<CallArgument> arguments) {
            final Scope.FunctionsBinding functions = scope.lookupFunction(name(function))
                    .orElseThrow(() -> new IllegalArgumentException("unknown function"));
            final Scope.CalleeBinding chosen = chooseFunction(functions, arguments, true);
            if (infersResultAtCall(chosen)) {
                // the call has an inference of its own, see separateCall, so the receiver gives it a copy of its type
                final List<IFunctionDefinitionFragment.Parameter> parameters = parametersOf(chosen);
                checkLabels(parameters.isEmpty() ? parameters : parameters.subList(1, parameters.size()), arguments);
                final CallArgument receiver = new CallArgument(null, false, parameterType -> {
                    Preconditions.checkArgument(TypeInference.isResolved(before.type()), SEPARATE_CALL_VALUE);
                    final TypeInference.Term type = TypeInference.known(TypeInference.resolve(before.type()));
                    if (parameterType != null) {
                        inference().requireSubtype(type, parameterType, ARGUMENT_MISMATCH);
                    }
                    return new Inferred(type, before.builder());
                });
                return separateCall(chosen, optionalTypeArguments(typeArguments), ImmutableList.<CallArgument>builder()
                        .add(receiver)
                        .addAll(arguments)
                        .build(), expected, mismatch);
            }
            final Inferred callee = reference(chosen, optionalTypeArguments(typeArguments));
            // a reference to a declared function has the parameters of the function
            final List<IFunctionDefinitionFragment.Parameter> parameters = Objects.requireNonNull(callee.parameters());
            checkLabels(parameters.isEmpty() ? parameters : parameters.subList(1, parameters.size()), arguments);
            // the receiver is inferred already, without a context, so its type is its own, and it must be a subtype of
            // the type of the first parameter
            final CallArgument receiver = new CallArgument(null, false, parameterType -> {
                if (parameterType != null) {
                    inference().requireSubtype(before.type(), parameterType, ARGUMENT_MISMATCH);
                }
                return before;
            });
            return inferCall(callee, ImmutableList.<CallArgument>builder()
                    .add(receiver)
                    .addAll(arguments)
                    .build(), expected, mismatch);
        }
    }

    /**
     * Infers the postfix that names the function of a module in a qualified name, see {@link #memberName}, with one
     * method for each alternative of the {@code postfix} and the {@code conditionPostfix} rules that can name it. The
     * postfix is a call of the function, {@code scan.foo(x)}, or a reference to it, {@code scan.foo}. Unlike a dot
     * call, the call has no receiver: its arguments are those in the parentheses and a trailing closure, and they have
     * the labels of the parameters of the function. The reference refers to the function, so a reference to a function
     * of another module, or to a function of the program of the same name, is another reference.
     */
    private final class MemberInferenceVisitor extends FrlIrParserBaseVisitor<Inferred> {
        /**
         * The module whose function the postfix names.
         */
        @Nonnull
        private final Scope.ModuleBinding module;
        /**
         * The type that the context of the postfix requires, if any.
         */
        @Nullable
        private final TypeInference.Term expected;
        /**
         * The message of the exception if the postfix cannot have the expected type.
         */
        @Nonnull
        private final String mismatch;

        private MemberInferenceVisitor(@Nonnull final Scope.ModuleBinding module,
                                       @Nullable final TypeInference.Term expected, @Nonnull final String mismatch) {
            this.module = module;
            this.expected = expected;
            this.mismatch = mismatch;
        }

        @Nonnull
        @Override
        public Inferred visitFieldPostfix(@Nonnull final FrlIrParser.FieldPostfixContext ctx) {
            return memberReference(ctx.nameAfterDot());
        }

        @Nonnull
        @Override
        public Inferred visitDotCallPostfix(@Nonnull final FrlIrParser.DotCallPostfixContext ctx) {
            final FrlIrParser.FunctionLabelsContext labels = ctx.callArguments().functionLabels();
            if (labels != null) {
                // scan.f(x:) names a function of the module by its full name, a function value
                final Inferred reference = reference(labeledFunction(members(ctx.nameAfterDot()), labels),
                        optionalTypeArguments(ctx.typeArguments()));
                return expected(new Inferred(reference.type(), reference.builder(), null, reference.choice()));
            }
            return memberCall(ctx.nameAfterDot(), ctx.typeArguments(), callArguments(ctx.callArguments()));
        }

        @Nonnull
        @Override
        public Inferred visitConditionFieldPostfix(@Nonnull final FrlIrParser.ConditionFieldPostfixContext ctx) {
            return memberReference(ctx.nameAfterDot());
        }

        @Nonnull
        @Override
        public Inferred visitConditionDotCallPostfix(@Nonnull final FrlIrParser.ConditionDotCallPostfixContext ctx) {
            return memberCall(ctx.nameAfterDot(), ctx.typeArguments(), callArguments(ctx.arguments()));
        }

        /**
         * Infers a reference to a function of the module. If the context requires a type, the reference must have
         * it, as a reference by a simple name must. The name must have one function, see {@link #onlyFunction}.
         */
        @Nonnull
        private Inferred memberReference(@Nonnull final FrlIrParser.NameAfterDotContext name) {
            return expected(reference(onlyFunction(members(name)), null));
        }

        /**
         * Requires the type of a reference to be a subtype of the type that the context requires, if it requires one.
         */
        @Nonnull
        private Inferred expected(@Nonnull final Inferred reference) {
            if (expected != null) {
                inference().requireSubtype(reference.type(), expected, mismatch);
            }
            return reference;
        }

        /**
         * Infers a call of a function of the module, as a call of a function by a simple name.
         *
         * @param typeArguments the type arguments after the name of the function, or {@code null} if there are none
         * @param arguments the arguments, in order
         */
        @Nonnull
        private Inferred memberCall(@Nonnull final FrlIrParser.NameAfterDotContext name,
                                    @Nullable final FrlIrParser.TypeArgumentsContext typeArguments,
                                    @Nonnull final List<CallArgument> arguments) {
            final Scope.CalleeBinding chosen = chooseFunction(members(name), arguments, false);
            if (infersResultAtCall(chosen)) {
                // the call has an inference of its own, see separateCall
                checkLabels(parametersOf(chosen), arguments);
                return separateCall(chosen, optionalTypeArguments(typeArguments), arguments, expected, mismatch);
            }
            final Inferred callee = reference(chosen, optionalTypeArguments(typeArguments));
            checkLabels(callee.parameters(), arguments);
            return inferCall(callee, arguments, expected, mismatch);
        }

        @Nonnull
        private Scope.FunctionsBinding members(@Nonnull final FrlIrParser.NameAfterDotContext name) {
            return module.memberFunctions(name(name)).orElseThrow(() -> new IllegalArgumentException(NO_SUCH_MEMBER));
        }
    }

    /**
     * Returns the parameters of a closure, with one method for each alternative of the {@code closureParameterClause}
     * rule. A parameter with a stated type gets a {@code Known} term. A parameter without a stated type gets a new
     * variable, which the context of the closure or its body fixes later. Example: in {@code { (x, y: int) in x }},
     * {@code x} gets a new variable {@code vX}, and {@code y} gets the term {@code known(int)}.
     */
    private final class ClosureParameterInferenceVisitor
            extends FrlIrParserBaseVisitor<ImmutableList<ClosureParameter>> {
        @Nonnull
        @Override
        public ImmutableList<ClosureParameter> visitParenthesizedClosureParameters(
                @Nonnull final FrlIrParser.ParenthesizedClosureParametersContext ctx) {
            final TypeInference inference = inference();
            return ctx.closureParameter()
                    .stream()
                    .map(parameter -> new ClosureParameter(name(parameter.identifier()), parameter.type() == null
                            ? inference.unknown()
                            : TypeInference.known(type(parameter.type()))))
                    .collect(ImmutableList.toImmutableList());
        }

        @Nonnull
        @Override
        public ImmutableList<ClosureParameter> visitBareClosureParameters(
                @Nonnull final FrlIrParser.BareClosureParametersContext ctx) {
            final TypeInference inference = inference();
            return ctx.identifier()
                    .stream()
                    .map(identifier -> new ClosureParameter(name(identifier), inference.unknown()))
                    .collect(ImmutableList.toImmutableList());
        }
    }

    /**
     * An expression during inference: the term of its type, and a builder for its fragment. The builder calls
     * {@code resolve} on its terms, so call it only after {@code solve()} ran for the inference of the statement.
     * Example: the literal {@code 42} gives the term {@code vL}, and a builder that makes an {@code ILiteralFragment}
     * with the type that {@code vL} resolves to.
     *
     * @param type the term of the type of the expression
     * @param builder builds the expression; call it only after the inference is solved
     * @param parameters the parameters of the declared function that the expression names, also of an overloaded
     *        one, or {@code null} if the expression does not name one. A call of the expression checks its arguments
     *        against the labels of these parameters.
     * @param choice the choice of the variant of an overloaded function that the expression refers to, see
     *        {@code TypeInference.choose}, or {@code null} if the expression is not a reference to an overloaded
     *        function
     */
    private record Inferred(@Nonnull TypeInference.Term type, @Nonnull Supplier<IExpressionFragment> builder,
                            @Nullable List<IFunctionDefinitionFragment.Parameter> parameters,
                            @Nullable TypeInference.Choice choice) {
        /**
         * Creates an expression that does not refer to an overloaded function.
         *
         * @param type the term of the type of the expression
         * @param builder builds the expression; call it only after the inference is solved
         * @param parameters the parameters of the declared function that the expression names, or {@code null}
         */
        private Inferred(@Nonnull final TypeInference.Term type, @Nonnull final Supplier<IExpressionFragment> builder,
                         @Nullable final List<IFunctionDefinitionFragment.Parameter> parameters) {
            this(type, builder, parameters, null);
        }

        /**
         * Creates an expression that does not name a declared function.
         *
         * @param type the term of the type of the expression
         * @param builder builds the expression; call it only after the inference is solved
         */
        private Inferred(@Nonnull final TypeInference.Term type, @Nonnull final Supplier<IExpressionFragment> builder) {
            this(type, builder, null, null);
        }
    }

    /**
     * The current field of a record that an expansion unrolls over, see {@link #packElements}.
     *
     * @param record the record, or {@code null} in the probe of a template, where the fields of a pack are not known
     * @param type the record type of the record, or {@code null} in the probe of a template
     * @param ordinal the position of the current field
     */
    private record PackElement(@Nullable Inferred record, @Nullable IRecordType type, int ordinal) {
    }

    /**
     * A field of a record constructor with an expansion, or a record whose fields it adds, see
     * {@link ExpressionInferenceVisitor#expandedRecord}.
     *
     * @param value the value of the field, or the record
     * @param name the name of the field, if it has one; empty for a record whose fields the constructor adds
     * @param addsFields whether the value is a record whose fields the constructor adds
     */
    private record RecordItem(@Nonnull Inferred value, @Nonnull Optional<String> name, boolean addsFields) {
    }

    /**
     * A call with an inference of its own, see {@link #separateCall}, after the inference of its callee and its
     * arguments.
     *
     * @param call the call, in the inference of the call
     * @param called gives the function that the call calls, after the inference is solved: the template, or the chosen
     *        variant
     * @param typeArguments gives the type arguments of the called function, after the inference is solved
     */
    private record SeparateCall(@Nonnull Inferred call, @Nonnull Supplier<IFunctionFragment> called,
                                @Nonnull Supplier<ImmutableList<IType>> typeArguments) {
    }

    /**
     * The exception if template instances are nested deeper than the limit, see
     * {@link FrlIrOptions#maxInstantiationDepth()}. Its message names the start of the chain of the template instances,
     * so the checks of the template instances around it do not add their names to it.
     */
    private static final class InstantiationLimitException extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        private InstantiationLimitException(@Nonnull final String message) {
            super(message);
        }
    }

    /**
     * A symbolic operator in an expression, with the type arguments that it gives to its function.
     *
     * @param operator the symbolic operator
     * @param typeArguments the type arguments after the operator, as in {@code a +<int, int> b}, or {@code null} if
     *        it has none
     */
    private record SymbolicOperatorUse(@Nonnull SymbolicOperator operator,
                                       @Nullable FrlIrParser.TypeArgumentsContext typeArguments) {
    }

    /**
     * An argument of a call during inference: the label that the call writes before the argument, and the function
     * that infers the argument for the type of its parameter.
     *
     * @param label the label before the argument, or {@code null} if the call writes none
     * @param isTrailingClosure whether the argument is a trailing closure, which has no label
     * @param inference infers the argument, given the term of the type of its parameter
     */
    private record CallArgument(@Nullable String label, boolean isTrailingClosure,
                                @Nonnull Function<TypeInference.Term, Inferred> inference) {
    }

    /**
     * The function of a module that a qualified name in an expression names, see {@link #memberName}.
     *
     * @param module the module
     * @param postfix the index of the postfix that names the function among the postfixes of the expression
     */
    private record MemberName(@Nonnull Scope.ModuleBinding module, int postfix) {
    }

    /**
     * A statement during inference: a builder for its fragment, and the term of its value. Only an expression
     * statement has a value. If the statement is the only one of a body, its value is the value of the body.
     *
     * @param builder builds the statement; call it only after the inference is solved
     * @param valueType the term of the value of the statement if the statement is an expression, and {@code null}
     *        otherwise
     */
    private record PendingStatement(@Nonnull Supplier<IStatementFragment> builder,
                                    @Nullable TypeInference.Term valueType) {
        /**
         * Returns a statement that is built already. Such a statement has no terms and no value: a definition, a
         * declaration, a type alias, a yield break without a reason, or a return without a value.
         */
        @Nonnull
        static PendingStatement built(@Nonnull final IStatementFragment statement) {
            return new PendingStatement(() -> statement, null);
        }
    }

    /**
     * Statements during inference: one builder for all of them, and the term of their value. As in Swift, the value is
     * the value of the only statement if there is exactly one and it is an expression. Example: the body of
     * {@code { x in h(x) }} has the value term of {@code h(x)}, the result type of the call.
     *
     * @param builder builds the statements; call it only after the inference is solved
     * @param valueType the term of the value of the statements, the value of the only one if it is an expression, and
     *        {@code null} if they have no value
     */
    private record PendingStatements(@Nonnull Supplier<ImmutableList<IStatementFragment>> builder,
                                     @Nullable TypeInference.Term valueType) {
    }

    /**
     * The signature of a function, read in the scope of the function.
     *
     * @param name the name of the function
     * @param typeParameters the type parameters of the function, in order
     * @param parameters the parameters of the function, in order
     * @param resultType the result type of the function: the one that it states, or the one that the visitor infers
     *        from its returns, see {@link #inferredResultType}
     * @param module the module that the function is a member of, or {@code null} if it is none
     */
    private record Signature(@Nonnull String name, @Nonnull ImmutableList<IGenericType> typeParameters,
                             @Nonnull ImmutableList<IFunctionDefinitionFragment.Parameter> parameters,
                             @Nonnull IType resultType, @Nullable IModuleFragment module) {
        /**
         * Returns the full name of the function, for a message, see {@link IFunctionFragment#fullName(String, List)}.
         *
         * @return the name and the labels of the parameters
         */
        @Nonnull
        String fullName() {
            return IFunctionFragment.fullName(name, IFunctionFragment.labels(parameters));
        }

        /**
         * Returns this signature with another result type, for a function whose result type the visitor infers, see
         * {@link #inferredResultType}.
         *
         * @param otherResultType the result type
         * @return the signature with that result type
         */
        @Nonnull
        Signature withResultType(@Nonnull final IType otherResultType) {
            return new Signature(name, typeParameters, parameters, otherResultType, module);
        }
    }

    /**
     * A template instance that a reference needs, which the checker checks after the outermost statement, see
     * {@link #checkNeededInstances}.
     *
     * @param identity the identity of the template instance
     * @param template the template
     * @param typeArguments the type arguments of the template instance
     * @param level 1 for a template instance that a statement of the program needs, and one more than the level of the
     *        template instance whose body needs it
     * @param neededBy the template instance whose body needs the template instance, or {@code null} for a statement of
     *        the program
     */
    private record NeededInstance(@Nonnull IFunctionIdentityFragment identity,
                                  @Nonnull IFunctionTemplateFragment template,
                                  @Nonnull ImmutableList<IType> typeArguments, int level,
                                  @Nullable NeededInstance neededBy) {
    }

    /**
     * An overloaded function whose block step 1 has declared, see {@link #declareOverloadedBlock}: the function, and
     * for each variant of the block what gives the variant in step 2.
     *
     * @param function the overloaded function
     * @param variants for each variant, in the order of the block: the extern variant, or the step that checks the
     *        body of the variant and gives its template or its definition
     */
    private record OverloadedBlock(@Nonnull IOverloadedFunctionFragment function,
                                   @Nonnull ImmutableList<Supplier<IFunctionFragment>> variants) {
        /**
         * Runs step 2 of the block: it checks the bodies of the variants, in the order of the block.
         *
         * @return the overloaded function with its variants
         */
        @Nonnull
        IOverloadedFunctionBlockFragment defined() {
            return new IOverloadedFunctionBlockFragment(function, variants.stream()
                    .map(Supplier::get)
                    .collect(ImmutableList.toImmutableList()));
        }
    }

    /**
     * A function that the block of a module defines, or a variant that the block of an overloaded function defines,
     * whose signature step 1 of the block declares before the checker checks the body, see {@link #moduleMembers} and
     * {@link #declareOverloadedBlock}. Until step 2 defines it, see {@link #defined}, its binding holds a declaration
     * of the signature, and a reference names it by its identity, see {@link #referenceToFunction}. A reference to a
     * generic one needs to know whether it is a template, which the probe of its body tells, see {@link #probed}. A
     * function that does not state its result type is defined earlier, at the first reference that needs its result
     * type, see {@link #definedOnDemand}.
     */
    private static final class PendingFunction {
        @Nonnull
        private final Signature signature;
        @Nullable
        private final IOverloadedFunctionFragment.Variant variant;
        @Nonnull
        private final ImmutableList<IAnnotationFragment> annotations;
        @Nonnull
        private final Supplier<ImmutableList<IFunctionDefinitionFragment.Parameter>> parameters;
        @Nullable
        private final FrlIrParser.TypeContext resultType;
        @Nonnull
        private final FrlIrParser.BlockContext block;
        @Nonnull
        private final Scope declaringScope;
        @Nonnull
        private final IFunctionDeclarationFragment declared;
        @Nonnull
        private ProbeState probeState = ProbeState.NOT_PROBED;
        /**
         * The definition of the function, once step 2 or a reference that needs the result type defines it, see
         * {@link #definedOnDemand}, or {@code null} before.
         */
        @Nullable
        private IFunctionDefinitionFragment definition;
        /**
         * Whether the checker checks the body of the function now.
         */
        private boolean isDefining;
        @Nullable
        private IFunctionTemplateFragment template;

        /**
         * Keeps a function that the block of a module defines, or a variant that the block of an overloaded function
         * defines.
         *
         * @param signature the signature of the function
         * @param variant the variant part, or {@code null} for a function that is not a variant
         * @param annotations the annotations of the function
         * @param parameters reads the parameters of the function in the current scope, as a template instance does
         *        again
         * @param resultType the result type that the function states, or {@code null} for a variant that states none,
         *        which must be a template
         * @param block the body of the function
         * @param declaringScope the scope that declares the function: the scope of the module, or the scope of the
         *        overloaded function
         * @param declared the declaration of the signature, which the binding holds until step 2 defines the function
         */
        private PendingFunction(@Nonnull final Signature signature,
                                @Nullable final IOverloadedFunctionFragment.Variant variant,
                                @Nonnull final ImmutableList<IAnnotationFragment> annotations,
                                @Nonnull final Supplier<ImmutableList<IFunctionDefinitionFragment.Parameter>>
                                        parameters,
                                @Nullable final FrlIrParser.TypeContext resultType,
                                @Nonnull final FrlIrParser.BlockContext block, @Nonnull final Scope declaringScope,
                                @Nonnull final IFunctionDeclarationFragment declared) {
            this.signature = signature;
            this.variant = variant;
            this.annotations = annotations;
            this.parameters = parameters;
            this.resultType = resultType;
            this.block = block;
            this.declaringScope = declaringScope;
            this.declared = declared;
        }
    }

    /**
     * The state of the probe of a generic function of the block of a module or of a generic variant, see
     * {@link #probed}.
     */
    private enum ProbeState {
        /**
         * The probe has not run.
         */
        NOT_PROBED,
        /**
         * The probe runs: a reference to the function counts as a reference to a template.
         */
        PROBING,
        /**
         * The probe has run, and the function is a template or not.
         */
        PROBED
    }

    /**
     * The probe of the body of a generic function: the checker infers the statements of the body, also of the
     * functions and closures in it, but builds no fragments. A call of an overloaded function whose argument types
     * depend on a type parameter is a dependent call, see {@code TypeInference.DEPENDENT}: it has no variant before a
     * template instance, so its fragments cannot be built. A body with such a call, or with a reference to a template
     * whose type arguments depend on a type parameter, makes the function a template, see
     * {@link IFunctionTemplateFragment}. A body without one is checked again, and built as before. The probe also notes
     * whether the body uses a variable of the body around the function, which a template cannot do.
     */
    private static final class Probe {
        /**
         * The scope of the function whose body is probed. A variable that is declared outside of it is a variable of
         * the body around the function.
         */
        @Nonnull
        private final Scope functionScope;
        /**
         * Whether the body has a dependent call, or a reference to a template whose type arguments depend on a type
         * parameter.
         */
        private boolean isDependent;
        /**
         * Whether the body uses a variable of the body around the function.
         */
        private boolean usesOuterVariable;
        /**
         * The type arguments of the references to templates in the current statement, which are known once the
         * inference of the statement is solved.
         */
        @Nonnull
        private final List<List<TypeInference.Term>> templateReferences = new ArrayList<>();

        private Probe(@Nonnull final Scope functionScope) {
            this.functionScope = functionScope;
        }

        /**
         * Records what a solved statement of the body says about the function: whether its inference has a dependent
         * call, and whether a reference to a template in it has type arguments that depend on a type parameter.
         */
        private void record(@Nonnull final TypeInference statementInference) {
            if (statementInference.hasDependentChoices()
                    || templateReferences.stream().flatMap(List::stream)
                            .anyMatch(TypeInference::dependsOnTypeParameters)) {
                isDependent = true;
            }
            templateReferences.clear();
        }
    }

    /**
     * A parameter of a closure during inference.
     *
     * @param name the name of the parameter
     * @param type the term of the type of the parameter: a {@code Known} term if the closure states the type, and a
     *        new variable otherwise
     */
    private record ClosureParameter(@Nonnull String name, @Nonnull TypeInference.Term type) {
    }
}
