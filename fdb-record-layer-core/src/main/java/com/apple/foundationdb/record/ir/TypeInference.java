/*
 * TypeInference.java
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

import com.apple.foundationdb.record.ir.Nullabilities.Nullability;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.fragments.ITagType;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IMetaType;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.google.common.base.Preconditions;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Infers the types of one statement, together with the closures and stream blocks in it. The visitor makes one
 * inference for each statement that it types on its own, see {@code FrlIrFragmentVisitor}. An inference finds the
 * types that a program leaves out:
 * <ul>
 *     <li>the type of each literal and of each record constructor;</li>
 *     <li>the type arguments of each reference to a generic function;</li>
 *     <li>the parameter types and the result type of each closure that does not state them;</li>
 *     <li>the variant of each call or reference of an overloaded function, also of each symbolic operator.</li>
 * </ul>
 *
 * <p>A type that the visitor does not know yet is an inference variable, a {@link Variable}. A {@link Term} is a type
 * that can contain inference variables. FRL-IR has no type promotion. Nullability gives the only subtypes: a value of
 * a type that is not nullable is also a value of the nullable version of the type, at every depth, see
 * {@link IType#isSubtypeOf}. So the visitor states two kinds of requirements:</p>
 * <ul>
 *     <li>An equation requires two terms to denote the same type, see {@link #unify}. A literal, a constructor, a
 *     closure, and a stream block get the expected type with an equation.</li>
 *     <li>A subtype requirement requires the type of a value to be a subtype of the expected type, see
 *     {@link #requireSubtype}. The visitor states one for each value with a type of its own, such as a name or a
 *     call.</li>
 * </ul>
 *
 * <p>Both kinds of requirements make the shapes of two types equal: the kinds of the types and of their parts,
 * without their nullabilities. Unification binds open variables for the shapes, or it fails. The nullability of each
 * part of a type is a {@link Nullability}, see {@link Nullabilities}. An equation makes the matching nullabilities of
 * two types equal. A subtype requirement adds a nullability constraint between them instead: if the nullability of
 * the value is "nullable", then the matching nullability of the expected type is "nullable". The direction is
 * reversed for the parameters of a function type, and the type of a meta type gets an equation. If one of the two
 * terms is an open variable, the inference binds it to the shape of the other term, with new open nullabilities. So
 * the variable can be nullable where the other term is not. If both terms are open variables, the inference defers
 * the requirement, and it checks the requirement when one of the two variables is bound.</p>
 *
 * <p>A nullability constraint from a value that is not nullable does not decide its target. So nullabilities can be
 * open at the end of the statement. Then {@link #solve()} decides them by the rule of Swift, see
 * {@link Nullabilities#tryDecide}. A nullability constraint has a nullability difference if its source is "not
 * nullable" and its target is "nullable". The rule chooses the values with the fewest nullability differences, and of
 * these the values that are "nullable" only where each other one of them is "nullable" too. Without a nullability
 * difference, the two types of each subtype requirement are equal. So a program that equations alone can type gets the
 * types that the equations give.</p>
 *
 * <p>An inference has three phases:</p>
 * <ol>
 *     <li>The visitor makes terms, and it states equations with {@link #unify} and subtype requirements with
 *     {@link #requireSubtype}.</li>
 *     <li>The visitor calls {@link #solve()}. It chooses the open variants of overloaded functions, it gives a default
 *     type to each open variable with a literal constraint, and it decides the open nullabilities.</li>
 *     <li>The builders of the fragments call {@link #resolve}, which converts each term to an {@link IType}.</li>
 * </ol>
 *
 * <p>Example: the third line of this program states no type.</p>
 * <pre>{@code
 * extern func apply<T, U>(f: (T) -> U, x: T) -> U
 * extern func h(y: bigint) -> string
 * let s = apply({ x in h(x) }, 42)
 * }</pre>
 * In the steps below, {@code vT}, {@code vU}, and the other names that start with {@code v} are inference variables.
 * {@code A := B} means that the inference binds the variable {@code A} to the term {@code B}.
 * <ol>
 *     <li>The reference to {@code apply} gets the term {@code ((vT) -> vU, vT) -> vU}, see {@link #instantiate}.</li>
 *     <li>The call unifies this term with {@code (vP1, vP2) -> vR}, which gives {@code vP1 := (vT) -> vU},
 *     {@code vT := vP2}, and {@code vU := vR}. The visitor does this before it infers the arguments. So each argument
 *     has an expected type.</li>
 *     <li>The closure gets the term {@code (vX) -> vC}. The visitor unifies it with the expected type {@code vP1},
 *     which gives {@code vX := vP2} and {@code vC := vR}.</li>
 *     <li>The body {@code h(x)} gives a string. Its type must be a subtype of the result type of the closure, so
 *     {@code vR} gets the shape {@code string} with an open nullability. The type of the argument {@code x} must be a
 *     subtype of the type of the parameter {@code y}, a bigint: {@code vP2} gets the shape {@code bigint}, and its
 *     nullability is "not nullable", because the parameter takes no nullable value.</li>
 *     <li>The literal {@code 42} gets {@code vL}, whose constraint permits only numeric types. Its expected type is
 *     {@code vP2}, which is a bigint now: {@code vL := bigint}.</li>
 *     <li>{@link #solve()} decides the open nullability of {@code vR}: "not nullable". The type of {@code h(x)} is a
 *     string that is not nullable, so "not nullable" gives no nullability difference.</li>
 *     <li>{@link #resolve} gives the types: {@code x} is a bigint, the closure is {@code (bigint) -> string},
 *     {@code 42} is a bigint, the type arguments of {@code apply} are {@code bigint} and {@code string}, and {@code s}
 *     is a string.</li>
 * </ol>
 *
 * <p>The unit of inference is a statement outside closures and stream blocks, together with each closure and each
 * stream block in it. Their statements use the inference of the statement that they are in, because the context of a
 * closure can come from any part of that statement, as in {@code apply({ x in x }, 1)}. Each other statement has its
 * own inference, also each statement of a function body. So {@code let a = 42} in a function body makes {@code a} an
 * int. In a closure, a later {@code let b: bigint = a} can still make {@code a} a bigint.</p>
 *
 * <p>Nullability is a property of a type, not a wrapper around a type. So a type parameter {@code T} that occurs as
 * {@code T?} denotes its type, made nullable. The equation {@code T? = int?} gives {@code T} the shape {@code int}
 * with a nullability of its own, which is "not nullable" unless another requirement makes {@code T} nullable. Then the
 * reference to the function fails when its fragment is built, since {@code T?} would be nullable twice, see
 * {@code IGenericType.checkNotNullableTwice}.</p>
 *
 * <p>A literal, a record constructor, and an array constructor are nullable only if a requirement makes them nullable.
 * So {@code let x = 42} makes {@code 42} an {@code int}, and {@code let x: int? = 42} makes it an {@code int?}. A
 * record constructor gets the record term of its fields with an open nullability, see {@link #recordConstructor}:
 * {@code (1, 2)} is a {@code record<int, int>}, and in {@code let r: record<int, int>? = (1, 2)} it is a
 * {@code record<int, int>?}. An array constructor gets the array term of its elements with an open nullability, see
 * {@link #arrayConstructor}. The value of each of them is never null, as the value of a closure and of an enum value.
 * Swift converts such a value to an optional where its context expects one, and FRL-IR counts their nullable types
 * where Swift counts these conversions:</p>
 * <ul>
 *     <li>A record constructor, a closure, or an enum value of a nullable type counts as one nullability difference,
 *     see {@link #neverNullNullability()}.</li>
 *     <li>A literal or an array constructor counts as a nullable literal in the choice of a variant if the requirements
 *     and the variants decide its type as nullable, see {@link #literalNullabilities()}. The choice of a variant
 *     compares this number before the nullability differences. The decision of the open nullabilities gives no cost
 *     to it, see {@link Nullabilities#tryDecide}.</li>
 * </ul>
 *
 * <p>A call or a reference of an overloaded function needs one more step: the choice of its variant, see
 * {@link #choose}. The reference gets the types of the overloaded function, with a new variable for each type
 * parameter, as for a generic function, and a new variable for the result type, which each variant states. The
 * inference makes the choice when exactly one variant fits these variables, that is, when the key of the variant and
 * its result type can be the types of the variables. A trial unification that is undone afterwards tests each variant.
 * The choice then binds the variables to the types of the variant. If more than one variant still fits at the end,
 * the inference compares the solutions of the statement, as Swift does: it takes the solutions with the fewest
 * literals whose kind is not their default kind, of these the solutions with the fewest literals that the requirements
 * make nullable,
 * of these the solutions with the fewest nullability differences, and on a tie the solution that is nullable only where
 * each other one is nullable too, see {@link #tryChooseByCost()}. If no such solution exists, {@link #solve()} fails,
 * and type arguments must select the variant.</p>
 *
 * <p>Example: after {@code overloaded func add<A, B>(a: A, b: B)} with the variants {@code add<int, int> -> int} and
 * {@code add<bigint, bigint> -> bigint}, the call {@code x + 1} with {@code x: int} gives the term
 * {@code (vA, vB) -> vR}. The type of the argument {@code x} must be a subtype of {@code vA}, so {@code vA} gets the
 * shape {@code int}, and only the first variant fits. The choice makes {@code vA}, {@code vB}, and {@code vR} denote
 * {@code int}. In {@code 1 + 2}, both variants fit. The first one leaves both literals at their default kind
 * {@code int}, and the second one makes them {@code bigint}, so the inference takes the first one. With the variants
 * {@code add<bigint, bigint>} and {@code add<float, float>} instead, each variant makes both literals of another kind.
 * The two solutions then have the same cost and different shapes, and the inference fails.</p>
 */
final class TypeInference {

    /**
     * The order in which an open variable picks its default type in {@link #solve()}: the first kind in this list
     * that its constraint permits. So an integer literal gets {@code int}, and a floating-point literal gets
     * {@code double}.
     */
    @Nonnull
    private static final ImmutableList<IPrimitiveType.Kind> DEFAULT_KINDS = ImmutableList.of(IPrimitiveType.Kind.INT,
            IPrimitiveType.Kind.DOUBLE, IPrimitiveType.Kind.STRING, IPrimitiveType.Kind.BOOLEAN);

    /**
     * The message of the exception if a field access names no field of its record.
     */
    @Nonnull
    static final String NO_SUCH_FIELD = "a field access needs the name or the ordinal of a field of its record";

    /**
     * The message of the exception if a nullable field access, {@code x?.f}, does not access a nullable record whose
     * type is known.
     */
    @Nonnull
    private static final String NULLABLE_FIELD_ACCESS =
            "a nullable field access, x?.f, needs a nullable record whose type is known at the access";

    /**
     * The message of the exception if no variant of an overloaded function fits a call or a reference of it.
     */
    @Nonnull
    private static final String NO_FITTING_VARIANT =
            "no variant of the overloaded function fits the types of the call or the reference";

    /**
     * The name of the dependent type, see {@link #DEPENDENT}. A name between backticks can hold almost any text, so no
     * name is reserved; the name is one that no program is expected to give a type parameter.
     */
    private static final String DEPENDENT_NAME = "the dependent type of a call in a generic body";

    /**
     * The dependent type: the type of a call of an overloaded function whose argument types depend on a type parameter
     * of the generic function around the call, as {@code equals(a, b)} with {@code a: T} in
     * {@code func same<T>(_ a: T, _ b: T)}. No variant can fit such a call before the type parameter has a concrete
     * type, so the variant of the call, and the type of the call, are known only in a template instance of the
     * function, as in a template of C++. Within the generic body, the dependent type absorbs each requirement that
     * involves it: an equation or a subtype requirement with it holds, and it binds each open variable of the other
     * term to the dependent type, so that a value computed from a dependent value is dependent too. A field of a
     * dependent record is dependent, and a call whose argument types are dependent is a dependent call. The checker
     * checks such a body only for the parts that do not depend on the type parameters, and it builds no fragments for
     * it, see {@code FrlIrFragmentVisitor}. The dependent type is a type parameter of its own name, so that it passes
     * from one statement to the next as a known type.
     */
    static final IGenericType DEPENDENT = new IGenericType(DEPENDENT_NAME, false);

    @Nonnull
    private static final String CONCATENATION_FIELDS =
            "the fields of a record that expands packs must have distinct names and field numbers";
    private static final String CONCATENATION_MISMATCH =
            "the record that expands packs does not fit the type that its context requires";
    private static final String TAG_OF_UNION = "a tag of a token must be a tag of its union, which is a tagged union";
    private static final String TAG_MISMATCH = "the token does not fit the type that its context requires";
    private static final String TAG_UNION_OPEN =
            "the union of a token without type arguments must be known from its context by the end of the statement";
    private static final String CONCATENATION_OPEN =
            "the fields of a pack must be known by the end of the statement";
    /**
     * The message of the exception if more than one variant of an overloaded function fits a call or a reference of it
     * with the lowest cost, and no such solution is nullable only where each other one is nullable too, see
     * {@link #tryChooseByCost()}.
     */
    @Nonnull
    private static final String AMBIGUOUS_VARIANT = "more than one variant of the overloaded function fits the call or "
            + "the reference with the fewest literals whose kind is not their default kind, then the fewest nullable "
            + "literals, and then the fewest nullability differences, and these variants differ in their shapes, or "
            + "each of them is nullable where another one is not; type arguments select one";

    /**
     * The start of the message of the exception if a search of the variants or of the nullabilities of one component of
     * a statement needs more calls than its limit, see {@link FrlIrOptions#maxVariantSearchNodes()}. The limit and
     * {@link #SEARCH_LIMIT_END} follow it.
     */
    @Nonnull
    static final String SEARCH_LIMIT_START = "a search for the variants or the nullabilities of this statement needs "
            + "more than ";

    /**
     * The end of the message of the exception if a search of the variants or of the nullabilities of one component of
     * a statement needs more calls than its limit, see {@link #SEARCH_LIMIT_START}.
     */
    @Nonnull
    static final String SEARCH_LIMIT_END = " calls; type arguments and stated types can make these choices without a "
            + "search";

    /**
     * The inference variables that this inference made, in the order of their creation. {@link #solve()} examines
     * them. The trail records each change, so a trial that ends without its changes also removes the variables that it
     * made, see {@link UndoableList}.
     */
    @Nonnull
    private final UndoableList<Variable> variables = new UndoableList<>(this::remember);

    /**
     * The choices of variants of overloaded functions that this inference makes, in the order of their creation, see
     * {@link #choose}.
     */
    @Nonnull
    private final List<Choice> choices = new ArrayList<>();

    /**
     * The literals of the statement, in the order of their creation, see {@link #literal}. The cost of a solution of
     * the statement counts those whose kind is not their default kind, see {@link #literalsOfOtherKinds()}.
     */
    @Nonnull
    private final List<InferredLiteral> literals = new ArrayList<>();

    /**
     * The terms of the literals of the statement other than {@code null}, and of its array constructors, in the order
     * of their creation. The choice of the variants counts those whose type the requirements make nullable, see
     * {@link #literalNullabilities()}.
     */
    @Nonnull
    private final List<Term> literalValues = new ArrayList<>();

    /**
     * The subtype requirements between two open variables, which the inference defers until one of the two variables
     * is bound, see {@link #requireSubtype}. The trail records each change, see {@link UndoableList}.
     */
    @Nonnull
    private final UndoableList<DeferredSubtypeRequirement> deferredRequirements = new UndoableList<>(this::remember);
    /**
     * The records that expand packs together with other fields, whose packs have no record structures yet, see
     * {@link #concatenation}. The trail records each change, see {@link UndoableList}.
     */
    @Nonnull
    private final UndoableList<DeferredConcatenation> deferredConcatenations = new UndoableList<>(this::remember);
    /**
     * The tokens of tags whose union comes from their context and is not known yet, see {@link #contextTag}. The trail
     * records each change, see {@link UndoableList}.
     */
    @Nonnull
    private final UndoableList<DeferredTag> deferredTags = new UndoableList<>(this::remember);

    /**
     * The nullabilities of the terms of this inference, and their equalities and constraints.
     */
    @Nonnull
    private final Nullabilities nullabilities;

    /**
     * Whether the statement is in the body of a generic function, where a call can be dependent, see
     * {@link #DEPENDENT}. There, {@link #propagate()} does not decide a choice that a later part of the statement can
     * still make dependent.
     */
    private final boolean isInGenericBody;

    /**
     * The limit of the number of calls of one search of the variants of a component of the statement, see
     * {@link #search} and {@link FrlIrOptions#maxVariantSearchNodes()}. The search of the nullabilities of a component
     * has the same limit, see {@link Nullabilities#tryDecide}.
     */
    private final int maxSearchCalls;

    /**
     * The number of calls of {@link #search} in the running search of the variants of a component.
     */
    private int searchCalls;

    /**
     * The actions that undo the changes of the running trials, the latest last, or {@code null} if no trial is
     * running, see {@link #startTrial}.
     */
    @Nullable
    private List<Runnable> trail;

    /**
     * The number of trials that are running. Trials nest: the search of {@link #tryChooseByCost()} keeps the variant of
     * a choice on trial while it tries the variants of the next choice, and all of {@link #solve()} can run in the
     * trial with default kinds, see {@link #solveWithDefaultKinds()}.
     */
    private int trialDepth;

    /**
     * Creates an inference for one statement outside the body of a generic function, with the default limit of the
     * variant search, see {@link FrlIrOptions#DEFAULT_MAX_VARIANT_SEARCH_NODES}.
     */
    TypeInference() {
        this(FrlIrOptions.DEFAULT_MAX_VARIANT_SEARCH_NODES, false);
    }

    /**
     * Creates an inference for one statement.
     *
     * @param maxSearchCalls the limit of the number of calls of one search of the variants or of the nullabilities of a
     *        component of the statement, at least 1, see {@link FrlIrOptions#maxVariantSearchNodes()}
     * @param isInGenericBody whether the statement is in the body of a generic function, where a call can be
     *        dependent, see {@link #DEPENDENT} and {@link #propagate()}
     */
    TypeInference(final int maxSearchCalls, final boolean isInGenericBody) {
        Preconditions.checkArgument(maxSearchCalls >= 1, "the limit of the variant search must be at least 1");
        this.maxSearchCalls = maxSearchCalls;
        this.isInGenericBody = isInGenericBody;
        this.nullabilities = new Nullabilities(this::remember, maxSearchCalls);
    }

    /**
     * Returns a term for a known type. Such a term contains no variables, and all its nullabilities are fixed. So each
     * inference can use it, and no inference can change it. The visitor uses it, for example, for a stated type, as in
     * {@code let x: bigint = 42}, and for the type of a function parameter.
     *
     * @param type the type
     * @return a term without inference variables
     */
    @Nonnull
    static Term known(@Nonnull final IType type) {
        return new Known(type);
    }

    /**
     * Returns whether a type is the dependent type, see {@link #DEPENDENT}, with either nullability.
     *
     * @param type the type
     * @return {@code true} if the type is the dependent type
     */
    static boolean isDependent(@Nonnull final IType type) {
        return type instanceof IGenericType genericType && DEPENDENT_NAME.equals(genericType.name());
    }

    /**
     * Returns whether a term denotes the dependent type, see {@link #DEPENDENT}.
     */
    private static boolean isDependent(@Nonnull final Term term) {
        final Term pruned = prune(term);
        return pruned instanceof Known known && isDependent(known.type())
                || pruned instanceof LeafTerm leafTerm && isDependent(leafTerm.type());
    }

    /**
     * Returns whether a term denotes a type that contains a type parameter, or the dependent type, see
     * {@link #DEPENDENT}. An open variable contains none yet. A type parameter occurs only in the body of a generic
     * function, so a call whose type arguments contain one is a call in such a body.
     *
     * @param term the term
     * @return {@code true} if the type of the term depends on a type parameter
     */
    static boolean dependsOnTypeParameters(@Nonnull final Term term) {
        final Term pruned = prune(term);
        if (pruned instanceof Known known) {
            return dependsOnTypeParameters(known.type());
        }
        if (pruned instanceof LeafTerm leafTerm) {
            return leafTerm.type() instanceof IGenericType;
        }
        if (pruned instanceof ArrayTerm arrayTerm) {
            return dependsOnTypeParameters(arrayTerm.elementType());
        }
        if (pruned instanceof RecordTerm recordTerm) {
            return recordTerm.fields().stream().anyMatch(field -> dependsOnTypeParameters(field.type()));
        }
        if (pruned instanceof FunctionTerm functionTerm) {
            return functionTerm.parameterTypes().stream().anyMatch(TypeInference::dependsOnTypeParameters)
                    || dependsOnTypeParameters(functionTerm.resultType());
        }
        if (pruned instanceof StreamTerm streamTerm) {
            return dependsOnTypeParameters(streamTerm.elementType());
        }
        if (pruned instanceof MetaTerm metaTerm) {
            return dependsOnTypeParameters(metaTerm.type());
        }
        if (pruned instanceof TagTerm tagTerm) {
            return dependsOnTypeParameters(tagTerm.union()) || dependsOnTypeParameters(tagTerm.member());
        }
        return false;
    }

    /**
     * Returns whether a type contains a type parameter, or the dependent type, see {@link #DEPENDENT}.
     *
     * @param type the type
     * @return {@code true} if the type depends on a type parameter
     */
    static boolean dependsOnTypeParameters(@Nonnull final IType type) {
        if (type instanceof IGenericType) {
            return true;
        }
        if (type instanceof IArrayType arrayType) {
            return dependsOnTypeParameters(arrayType.elementType());
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields().stream().anyMatch(field -> dependsOnTypeParameters(field.type()));
        }
        if (type instanceof IFunctionType functionType) {
            return functionType.parameterTypes().stream().anyMatch(TypeInference::dependsOnTypeParameters)
                    || dependsOnTypeParameters(functionType.resultType());
        }
        if (type instanceof IStreamType streamType) {
            return dependsOnTypeParameters(streamType.elementType());
        }
        if (type instanceof IMetaType metaType) {
            return dependsOnTypeParameters(metaType.type());
        }
        if (type instanceof IUnionType || type instanceof ITagType || type instanceof ITagsType) {
            return IGenericType.parts(type).stream().anyMatch(TypeInference::dependsOnTypeParameters);
        }
        return false;
    }

    /**
     * Returns whether this inference has a dependent call: a choice of a variant whose type arguments depend on a type
     * parameter, see {@link #DEPENDENT}. Such a choice has no variant, so the visitor must not build its fragments.
     *
     * @return {@code true} if a choice of this inference is dependent
     */
    boolean hasDependentChoices() {
        return choices.stream().anyMatch(choice -> choice.isDependent);
    }

    /**
     * Binds each open variable of a term to the dependent type, see {@link #DEPENDENT}: a requirement between the term
     * and a dependent term holds, and the parts of the term that the requirement would determine become dependent.
     *
     * <p>Each other requirement can only remove variants from those that fit a choice. The dependent type can make
     * more variants fit, because a requirement that it absorbs holds for each type. Example: an open variable whose
     * constraint permits only {@code int} lets no variant with the result type {@code string} fit. Once the variable is
     * the dependent type, the variant fits. So the method gives each open choice all its variants again, see
     * {@link Choice#fitting}.</p>
     */
    private void absorb(@Nonnull final Term term) {
        for (final Choice choice : choices) {
            if (choice.isOpen() && choice.fitting.size() < choice.variants.size()) {
                setFitting(choice, choice.variants);
            }
        }
        bindOpenVariablesToDependent(term);
    }

    /**
     * Binds each open variable of a term to the dependent type, see {@link #absorb}.
     */
    private void bindOpenVariablesToDependent(@Nonnull final Term term) {
        final Term pruned = prune(term);
        if (pruned instanceof VariableTerm variableTerm) {
            setBinding(variableTerm.variable(), new Known(DEPENDENT));
        } else if (pruned instanceof ArrayTerm arrayTerm) {
            bindOpenVariablesToDependent(arrayTerm.elementType());
        } else if (pruned instanceof RecordTerm recordTerm) {
            recordTerm.fields().forEach(field -> bindOpenVariablesToDependent(field.type()));
        } else if (pruned instanceof FunctionTerm functionTerm) {
            functionTerm.parameterTypes().forEach(this::bindOpenVariablesToDependent);
            bindOpenVariablesToDependent(functionTerm.resultType());
        } else if (pruned instanceof StreamTerm streamTerm) {
            bindOpenVariablesToDependent(streamTerm.elementType());
        } else if (pruned instanceof MetaTerm metaTerm) {
            bindOpenVariablesToDependent(metaTerm.type());
        } else if (pruned instanceof TagTerm tagTerm) {
            bindOpenVariablesToDependent(tagTerm.union());
            bindOpenVariablesToDependent(tagTerm.member());
        }
    }

    /**
     * Marks each open choice whose type arguments depend on a type parameter as dependent, see {@link #DEPENDENT}. No
     * variant can fit such a choice, since the key of a variant is concrete. So the choice gets no variant, and its
     * result type becomes dependent. The deferred concatenations of the pattern instances of its variants are removed,
     * see {@link #dropConcatenationsOfOtherVariants}.
     *
     * <p>A dependent result type can make another choice dependent. So after each pass over the choices that marks a
     * choice, the method checks the deferred requirements, and it repeats the pass until it marks no choice. Example:
     * in {@code func clamp<T>(_ x: T, _ lo: T) -> T { return min(3, max(x, lo)) }}, the visitor makes the choice of
     * {@code min} before the choice of {@code max}. So the first pass marks only {@code max}. Then the deferred
     * requirement between the result type of {@code max} and the type of the second parameter of {@code min} makes that
     * type dependent, and the second pass marks {@code min}. Without the second pass, {@link #propagate()} would test
     * the variants of {@code min} after the call, and no variant gives the result type {@code T}.</p>
     *
     * @return the message of the deferred requirement that fails, or {@code null} if none fails
     */
    @Nullable
    private String tryMarkDependentChoices() {
        boolean marked = true;
        while (marked) {
            marked = false;
            for (final Choice choice : choices) {
                if (choice.isOpen()
                        && choice.typeArguments.stream().anyMatch(TypeInference::dependsOnTypeParameters)) {
                    setDependent(choice);
                    absorb(choice.resultType);
                    dropConcatenationsOfOtherVariants(choice, null);
                    marked = true;
                }
            }
            if (marked) {
                final DeferredSubtypeRequirement failed = checkDeferredRequirements();
                if (failed != null) {
                    return failed.message();
                }
            }
        }
        return null;
    }

    /**
     * Returns whether a term contains no open variable and no open nullability, so that {@link #resolve} cannot fail
     * for it. The visitor uses this method before it copies the type of a variable of another inference.
     *
     * @param term the term
     * @return {@code true} if the term can be resolved without solving anything
     */
    static boolean isResolved(@Nonnull final Term term) {
        final List<Object> openParts = new ArrayList<>();
        addOpenParts(term, openParts);
        return openParts.isEmpty();
    }

    /**
     * Adds the open parts of a term to a list: each open variable, and the representative of each open nullability.
     * These are the parts of the type of the term that the solution of the statement still decides. A part can occur
     * more than one time.
     */
    private static void addOpenParts(@Nonnull final Term term, @Nonnull final List<Object> openParts) {
        final Term pruned = prune(term);
        if (pruned instanceof VariableTerm variableTerm) {
            // a bound variable does not occur in a pruned term
            openParts.add(variableTerm.variable());
        } else if (pruned instanceof LeafTerm leafTerm) {
            addIfOpen(leafTerm.nullability(), openParts);
        } else if (pruned instanceof ArrayTerm arrayTerm) {
            addIfOpen(arrayTerm.nullability(), openParts);
            addOpenParts(arrayTerm.elementType(), openParts);
        } else if (pruned instanceof RecordTerm recordTerm) {
            addIfOpen(recordTerm.nullability(), openParts);
            recordTerm.fields().forEach(field -> addOpenParts(field.type(), openParts));
        } else if (pruned instanceof FunctionTerm functionTerm) {
            addIfOpen(functionTerm.nullability(), openParts);
            functionTerm.parameterTypes().forEach(parameterType -> addOpenParts(parameterType, openParts));
            addOpenParts(functionTerm.resultType(), openParts);
        } else if (pruned instanceof StreamTerm streamTerm) {
            addOpenParts(streamTerm.elementType(), openParts);
        } else if (pruned instanceof MetaTerm metaTerm) {
            addOpenParts(metaTerm.type(), openParts);
        } else if (pruned instanceof TagTerm tagTerm) {
            addOpenParts(tagTerm.union(), openParts);
            addOpenParts(tagTerm.member(), openParts);
        }
        // a known term has no open parts
    }

    /**
     * Adds the representative of a nullability to a list if the nullability is open, see {@link #addOpenParts}.
     */
    private static void addIfOpen(@Nonnull final Nullability nullability, @Nonnull final List<Object> openParts) {
        if (!Nullabilities.isDecided(nullability)) {
            openParts.add(nullability.representative());
        }
    }

    /**
     * Returns a term for the type of a literal: a new variable with the constraint of the literal kind. The constraint
     * permits only the types that the literal can have. Example: {@code 42} gets a variable that can become a numeric
     * type, and {@code null} gets a variable that can become only a nullable type. The method records each literal
     * whose kind has a default kind, so that the cost of a solution can count the literals of another kind, see
     * {@link #literalsOfOtherKinds()}, and the literals whose type the requirements make nullable, see
     * {@link #literalNullabilities()}.
     * {@code null} has no default kind.
     *
     * @param kind the kind of the literal
     * @return a term for the type of the literal
     */
    @Nonnull
    Term literal(@Nonnull final LiteralKind kind) {
        final Variable variable = newVariable(kind.constraint);
        final Term term = new VariableTerm(variable, false);
        defaultKind(kind.constraint).ifPresent(defaultKind -> {
            literals.add(new InferredLiteral(variable, defaultKind));
            literalValues.add(term);
        });
        return term;
    }

    /**
     * Returns a term for the type of a record constructor: the record of the fields, with an open nullability. An
     * equation with the context can make the record nullable, as it can make a literal nullable, and without one,
     * {@link #solve()} makes it the record that is not nullable. A nullable record counts as one nullability
     * difference, see {@link #neverNullNullability()}. A field access needs a record that is not nullable, so it
     * decides the nullability, see {@link #fieldType}. Example: {@code (1, null)} gets the term
     * {@code record<vA, vB>}, with an open nullability, where {@code vA} and {@code vB} are the variables of the two
     * literals. A field has a number only if an expansion adds it from a record whose field has one: with
     * {@code a: record<id(1): int>}, {@code #record(repeat each a)} gets the term {@code record<id(1): int>}, see
     * {@link #expansionValue}.
     *
     * @param fieldTypes the terms of the types of the fields, in order
     * @param names the names of the fields, in order, and an empty name for a field without one
     * @param numbers the numbers of the fields, in order, and an empty number for a field without one
     * @return a term for the type of the record constructor
     */
    @Nonnull
    Term recordConstructor(@Nonnull final List<Term> fieldTypes, @Nonnull final List<Optional<String>> names,
                           @Nonnull final List<Optional<Integer>> numbers) {
        final ImmutableList.Builder<FieldTerm> fields = ImmutableList.builder();
        for (int i = 0; i < fieldTypes.size(); i++) {
            fields.add(new FieldTerm(fieldTypes.get(i), names.get(i), numbers.get(i)));
        }
        return new RecordTerm(neverNullNullability(), fields.build());
    }

    /**
     * What an expansion that adds the fields of records does with the value of one of its copies, see
     * {@link #expansionValue}.
     */
    enum ExpansionValue {
        /**
         * The value is a record with known fields that is not nullable, or that can still be one: the expansion adds
         * its fields.
         */
        RECORD,
        /**
         * The value is not a record, or it is a nullable record: the expansion adds it as one field.
         */
        FIELD,
        /**
         * The type of the value is an open variable that can still become a record, so the expansion cannot decide.
         */
        UNKNOWN
    }

    /**
     * Returns what an expansion that adds the fields of records does with the value of a copy, as in
     * {@code #record(repeat each flatten(each x))}: a record adds its fields, and another value adds one field. The
     * method changes nothing in the inference, so it does not decide the nullability of a record; a later
     * {@link #packFields} of a record does.
     *
     * @param term the term of the type of the value
     * @return what the expansion does with the value
     */
    @Nonnull
    ExpansionValue expansionValue(@Nonnull final Term term) {
        final Term decomposed = decompose(prune(term));
        if (decomposed instanceof VariableTerm variableTerm) {
            return canBeRecord(variableTerm) ? ExpansionValue.UNKNOWN : ExpansionValue.FIELD;
        }
        if (decomposed instanceof RecordTerm recordTerm) {
            final Nullability nullability = recordTerm.nullability();
            return Nullabilities.isDecided(nullability) && Nullabilities.isNullable(nullability)
                    ? ExpansionValue.FIELD
                    : ExpansionValue.RECORD;
        }
        return ExpansionValue.FIELD;
    }

    /**
     * Returns a term for the type of a record constructor whose type arguments state its fields, as in
     * {@code #record<id(1): bigint>(id: 5)}: the stated record type with an open nullability. The type arguments state
     * the types, the names, and the numbers of the fields, but not the nullability, so the context can still make the
     * record nullable, and a nullable record counts as one nullability difference, as for
     * {@link #recordConstructor(List, List, List)}.
     *
     * @param type the record type that the type arguments state; its nullability does not count
     * @return a term for the type of the record constructor
     */
    @Nonnull
    Term recordConstructor(@Nonnull final IRecordType type) {
        return withTop(decompose(new Known(type.withNullability(false))), neverNullNullability());
    }

    /**
     * Returns a term for the type of an array constructor: the array of the elements, with an open nullability. As for
     * a record constructor, an equation can make the array nullable, and without one, {@link #solve()} makes it the
     * array that is not nullable. A nullable array counts as a nullable literal, as in Swift, where an array literal
     * is a literal, see {@link #literalNullabilities()}. Example: {@code [1, 2]} gets the term {@code [vE]}, with an
     * open nullability, where {@code vE} is the variable of the elements.
     *
     * @param elementType the term of the type of the elements
     * @return a term for the type of the array constructor
     */
    @Nonnull
    Term arrayConstructor(@Nonnull final Term elementType) {
        final Term term = new ArrayTerm(nullabilities.newNullability(), elementType);
        literalValues.add(term);
        return term;
    }

    /**
     * Returns a term for the type of a closure: the function type of its parameters and its result, with an open
     * nullability. A closure gets the expected type with an equation. Its value is never null, so the expected type can
     * also be a nullable function type, which counts as one nullability difference, see
     * {@link #neverNullNullability()}. Its fragment then has the function type that is not nullable, a subtype of the
     * nullable one.
     *
     * @param parameterTypes the terms for the types of the parameters
     * @param resultType the term for the result type
     * @return a term for the type of the closure
     */
    @Nonnull
    Term closure(@Nonnull final List<Term> parameterTypes, @Nonnull final Term resultType) {
        return new FunctionTerm(neverNullNullability(), ImmutableList.copyOf(parameterTypes), resultType);
    }

    /**
     * Returns a term for the type of an enum value of an enum type, with an open nullability. Like a literal, the
     * value takes the type of its context, nullable or not. A nullable type counts as one nullability difference, see
     * {@link #neverNullNullability()}.
     *
     * @param type the enum type
     * @return a term for the type of the enum value
     */
    @Nonnull
    Term enumValue(@Nonnull final IEnumType type) {
        return new LeafTerm(type.withNullability(false), neverNullNullability());
    }

    /**
     * Returns a new open nullability for the type of a value that is never null: a record constructor, a closure, or an
     * enum value. The value gets the type of its context with an equation, so its type can be nullable. A nullability
     * constraint from "not nullable" to the new nullability makes a nullable type one nullability difference, as for a
     * value of a type that is not nullable where a nullable type is expected. Swift counts these values in the same
     * way, in the choice of overloads and in the inference of type arguments: a tuple, a closure, or an enum value
     * whose context expects an optional is converted to one.
     */
    @Nonnull
    private Nullability neverNullNullability() {
        final Nullability nullability = nullabilities.newNullability();
        // a source that is "not nullable" decides nothing, so the constraint cannot fail
        Verify.verify(nullabilities.constrain(Nullabilities.NOT_NULLABLE, nullability));
        return nullability;
    }

    /**
     * Returns the nullability at the top of the type of each literal and each array constructor of the statement, see
     * {@link #literalValues}, for the cost of the nullabilities in the choice of variants, see
     * {@link Nullabilities#tryCheapestCost}. A literal whose type is still an open variable has no nullability yet: it
     * gets a default type that is not nullable at the end of {@link #solve()}.
     */
    @Nonnull
    private List<Nullability> literalNullabilities() {
        final List<Nullability> result = new ArrayList<>(literalValues.size());
        for (final Term value : literalValues) {
            final Term decomposed = decompose(prune(value));
            if (!(decomposed instanceof VariableTerm)) {
                result.add(top(decomposed));
            }
        }
        return result;
    }

    /**
     * Returns whether the shape of the type that a term denotes is known: whether the term is not an open variable.
     * The nullabilities of the term can still be open.
     *
     * @param term the term
     * @return {@code true} if the term has a shape
     */
    static boolean hasShape(@Nonnull final Term term) {
        return !(prune(term) instanceof VariableTerm);
    }

    /**
     * Returns the enum type that a term denotes, without its nullability, if its shape is known to be an enum type.
     * The nullability of the term can still be open.
     *
     * @param term the term
     * @return the enum type that is not nullable, or {@code null} if the term does not denote a known enum type
     */
    @Nullable
    static IEnumType enumShape(@Nonnull final Term term) {
        final Term decomposed = decompose(prune(term));
        if (decomposed instanceof LeafTerm leafTerm && leafTerm.type() instanceof IEnumType enumType) {
            return enumType;
        }
        return null;
    }

    /**
     * Returns a term for a type that is not known yet: a new variable without a constraint. Example: the visitor makes
     * one for the result type of a call, and one for each parameter of a closure that does not state its type.
     *
     * @return a term for an unknown type
     */
    @Nonnull
    Term unknown() {
        return new VariableTerm(newVariable(Constraint.ANY), false);
    }

    /**
     * Returns a term for a function type that is not nullable, the type that the callee of a call must have.
     *
     * @param parameterTypes the terms for the types of the parameters
     * @param resultType the term for the result type
     * @return a term for the function type
     */
    @Nonnull
    Term function(@Nonnull final List<Term> parameterTypes, @Nonnull final Term resultType) {
        return new FunctionTerm(Nullabilities.NOT_NULLABLE, ImmutableList.copyOf(parameterTypes), resultType);
    }

    /**
     * Returns a term for a stream type.
     *
     * @param elementType the term for the type of the elements
     * @return a term for the stream type
     */
    @Nonnull
    Term stream(@Nonnull final Term elementType) {
        return new StreamTerm(elementType);
    }

    /**
     * Returns a term for a meta type, the type of a type token. A token is never nullable.
     *
     * @param type the term for the type that the token denotes
     * @return a term for the meta type
     */
    @Nonnull
    Term meta(@Nonnull final Term type) {
        return new MetaTerm(type);
    }

    /**
     * Returns the term of the token of tags of a union whose union comes from the context of the token, as in
     * {@code typeFilter(all, #tag(.Restaurant))}: {@code tag<vU, vT>}, or {@code tags<vU, vS>} for several tags. Once
     * {@code vU} is a tagged union, a deferred requirement binds {@code vT} to the member type of the tag, or
     * {@code vS} to the sub-union of the tags, see {@link #checkDeferredTags}. The union must be known by the end of
     * the statement.
     *
     * @param tagNames the names of the tags, at least one, which are distinct
     * @param isTags whether the token is for several members, {@code #tags}
     * @return the term of the token
     */
    @Nonnull
    Term contextTag(@Nonnull final List<String> tagNames, final boolean isTags) {
        final Variable union = newVariable(Constraint.ANY);
        final Variable member = newVariable(Constraint.ANY);
        final DeferredTag tag = new DeferredTag(new VariableTerm(union, false), ImmutableList.copyOf(tagNames),
                new VariableTerm(member, false), isTags);
        deferredTags.add(tag);
        return new TagTerm(isTags, tag.union(), tag.member());
    }

    /**
     * Returns the term of the union that the token type of a term names, if the term denotes a token type whose union
     * is known: the union of {@code tag<U, T>} or {@code tags<U, S>}.
     *
     * @param term the term
     * @return the union, or empty if the term is not of a token type, or if its union is not known
     */
    @Nonnull
    static Optional<IUnionType> tokenUnion(@Nonnull final Term term) {
        return decompose(prune(term)) instanceof TagTerm tagTerm ? knownUnion(tagTerm.union()) : Optional.empty();
    }

    /**
     * Returns the union type that a term denotes, without its nullability, if its structure is known, as for the value
     * of a narrowing with a tag literal, {@code u by .X}, whose union must be known where the narrowing is written.
     *
     * @param term the term
     * @return the union, not nullable, or empty if the term does not denote a known union
     */
    @Nonnull
    static Optional<IUnionType> unionOf(@Nonnull final Term term) {
        return knownUnion(term).map(union -> union.withNullability(false));
    }

    /**
     * Returns the terms of the union and of the member type of a term of a token type: those of {@code U} and
     * {@code T} for {@code tag<U, T>}, and of {@code U} and {@code S} for {@code tags<U, S>}.
     *
     * @param token the term of the token
     * @return the two terms, the union first, or empty if the term does not denote a token type
     */
    @Nonnull
    static Optional<List<Term>> tokenParts(@Nonnull final Term token) {
        return decompose(prune(token)) instanceof TagTerm tagTerm
                ? Optional.of(ImmutableList.of(tagTerm.union(), tagTerm.member()))
                : Optional.empty();
    }

    /**
     * Returns the union type that a term denotes, if its structure is known: a known union type, or a leaf of a union
     * type, whose nullability can still be open.
     */
    @Nonnull
    private static Optional<IUnionType> knownUnion(@Nonnull final Term term) {
        final Term decomposed = decompose(prune(term));
        return decomposed instanceof LeafTerm leafTerm && leafTerm.type() instanceof IUnionType union
                ? Optional.of(union)
                : Optional.empty();
    }

    /**
     * Returns a term for an array type that is not nullable.
     *
     * @param elementType the term for the type of the elements
     * @return a term for the array type
     */
    @Nonnull
    Term array(@Nonnull final Term elementType) {
        return new ArrayTerm(Nullabilities.NOT_NULLABLE, elementType);
    }

    /**
     * Returns the type of a reference to a generic function. The method makes a new variable for each type parameter,
     * and it puts this variable at each occurrence of the type parameter. These variables are the type arguments of the
     * reference. Each reference makes new variables, so each call can have different type arguments.
     *
     * <p>Example: for {@code apply<T, U>(f: (T) -> U, x: T) -> U}, the method makes {@code vT} and {@code vU}. It
     * returns the term {@code ((vT) -> vU, vT) -> vU} and the type arguments {@code vT} and {@code vU}. The two
     * occurrences of {@code T} are two different {@code VariableTerm} records, but both refer to {@code vT}. So one
     * binding of {@code vT} changes both occurrences.</p>
     *
     * @param typeParameters the type parameters of the function
     * @param type the type of the function, in terms of its type parameters
     * @return the type of the reference and the type arguments
     */
    @Nonnull
    Instantiation instantiate(@Nonnull final List<IGenericType> typeParameters, @Nonnull final IFunctionType type) {
        final Map<String, Variable> substitution = substitution(typeParameters);
        return new Instantiation(toTerm(type, substitution), typeArguments(typeParameters, substitution));
    }

    /**
     * Returns the type of a reference to an overloaded function, whose variant is not chosen yet. The method makes a
     * new variable for each type parameter, as for a generic function. These variables are the type arguments of the
     * reference, which {@link #choose} relates to the keys of the variants. The result type is the given term, since
     * each variant states its own result type.
     *
     * <p>Example: for {@code overloaded func add<A, B>(a: A, b: B)} and the result type {@code vR}, the method makes
     * {@code vA} and {@code vB}, and it returns the term {@code (vA, vB) -> vR}.</p>
     *
     * @param typeParameters the type parameters of the overloaded function
     * @param parameterTypes the types of the parameters, in terms of the type parameters
     * @param resultType the term of the result type of the reference
     * @return the type of the reference and the type arguments
     */
    @Nonnull
    Instantiation instantiate(@Nonnull final List<IGenericType> typeParameters,
                              @Nonnull final List<IType> parameterTypes, @Nonnull final Term resultType) {
        final Map<String, Variable> substitution = substitution(typeParameters);
        return new Instantiation(new FunctionTerm(Nullabilities.NOT_NULLABLE, parameterTypes.stream()
                .map(parameterType -> toTerm(parameterType, substitution))
                .collect(ImmutableList.toImmutableList()), resultType), typeArguments(typeParameters, substitution));
    }

    /**
     * Returns a new variable for each type parameter, by the name of the type parameter.
     */
    @Nonnull
    private Map<String, Variable> substitution(@Nonnull final List<IGenericType> typeParameters) {
        final ImmutableMap.Builder<String, Variable> substitution = ImmutableMap.builder();
        for (final IGenericType typeParameter : typeParameters) {
            // the variable of a pack stands for the record of the fields of the pack
            substitution.put(typeParameter.name(),
                    newVariable(typeParameter.isPack() ? Constraint.RECORD : Constraint.ANY));
        }
        return substitution.build();
    }

    /**
     * Returns the terms of the variables of the type parameters, in the order of the type parameters.
     */
    @Nonnull
    private static ImmutableList<Term> typeArguments(@Nonnull final List<IGenericType> typeParameters,
                                                     @Nonnull final Map<String, Variable> substitution) {
        return typeParameters.stream()
                .<Term>map(typeParameter -> new VariableTerm(substitution.get(typeParameter.name()), false))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Starts the choice of the variant of an overloaded function for a call or a reference of it. The choice is made
     * as soon as exactly one variant fits, see {@link #propagate()}, and at the latest in {@link #solve()}, where the
     * cost of the solutions of the statement decides: first the number of literals whose kind is not their default
     * kind, then the number of literals that the requirements make nullable, then the number of nullability
     * differences, see
     * {@link #tryChooseByCost()}. A variant fits if its key can be
     * the type arguments of the reference and its result type can be the result type of the reference.
     *
     * <p>Example: in {@code x + 1} with {@code x: int} and the variants {@code add<int, int> -> int} and
     * {@code add<bigint, bigint> -> bigint}, only the first variant fits once the argument {@code x} gives {@code vA}
     * the shape {@code int}. Explicit type arguments, as in {@code x +<int, int> 1}, bind the variables before the
     * choice, so at most one variant fits, because no two variants have the same key.</p>
     *
     * @param typeArguments the terms of the type arguments of the reference, see {@link #instantiate}
     * @param resultType the term of the result type of the reference
     * @param variants the variants that the reference can call: those declared before the reference
     * @return the choice, whose variant is known after {@link #solve()}
     */
    @Nonnull
    Choice choose(@Nonnull final List<Term> typeArguments, @Nonnull final Term resultType,
                  @Nonnull final List<IFunctionFragment> variants) {
        final ImmutableMap.Builder<IFunctionFragment, PatternInstance> patterns = ImmutableMap.builder();
        for (final IFunctionFragment variant : variants) {
            if (!variant.typeParameters().isEmpty()) {
                patterns.put(variant, patternInstance(variant));
            }
        }
        final Choice choice = new Choice(ImmutableList.copyOf(typeArguments), resultType,
                ImmutableList.copyOf(variants), patterns.build());
        choices.add(choice);
        return choice;
    }

    /**
     * Returns the terms of a variant with a pattern key for one choice: a new variable for each type parameter of the
     * variant, and the key and the result type with these variables in place of the type parameters, as for a
     * reference to a generic function, see {@link #instantiate}. A choice that takes the variant binds the variables.
     * A type that expands a pack together with other fields or packs makes a deferred concatenation, see
     * {@link #concatenation}. The pattern instance keeps these concatenations, so that a choice that does not take the
     * variant can remove them, see {@link #dropConcatenationsOfOtherVariants}.
     *
     * <p>Example: for the variant {@code variant<T> <[T], [T]> -> int} of {@code compare}, the method makes
     * {@code vT}, and the terms are {@code [vT]}, {@code [vT]}, and {@code int}.</p>
     */
    @Nonnull
    private PatternInstance patternInstance(@Nonnull final IFunctionFragment variant) {
        final List<IGenericType> typeParameters = variant.typeParameters();
        final Map<String, Variable> substitution = substitution(typeParameters);
        final int concatenationsBefore = deferredConcatenations.size();
        final ImmutableList<Term> terms = variantTypes(variant)
                .stream()
                .map(type -> toTerm(type, substitution))
                .collect(ImmutableList.toImmutableList());
        final ImmutableList<DeferredConcatenation> concatenations =
                deferredConcatenations.copyOfRange(concatenationsBefore, deferredConcatenations.size());
        return new PatternInstance(terms, typeArguments(typeParameters, substitution), concatenations);
    }

    /**
     * Makes each open choice of a variant that exactly one variant fits, see {@link #choose}. This is rule 1 of the
     * choice of variants. A choice binds variables, so it can decide other choices; the method repeats until no choice
     * changes. The visitor calls it after each call, so that the type of a call of an overloaded function is known as
     * early as possible, for example for a field access on its result.
     *
     * <p>More requirements can only remove variants from those that fit. So a choice that one variant fits keeps that
     * variant, and a choice that no variant fits fails at once. In the body of a generic function, a later requirement
     * can also make a call dependent, see {@link #DEPENDENT}, and a dependent call takes no variant. So there, the
     * method skips each choice that can still become dependent, see {@link #canBecomeDependent}. At the end of the
     * statement, {@link #solve()} tests these choices too.</p>
     *
     * <p>Example: in {@code func f<T>(_ x: T) -> int { let g = { v in #record(a: one(v), b: same(v, x)) }; ... }}, the
     * type of the closure parameter {@code v} is open after the call {@code one(v)}. If the method committed the only
     * variant {@code one<int>} there, {@code v} would be an {@code int}, and the call {@code same(v, x)} would fail.
     * But {@code same(v, x)} makes the type of {@code v} the type {@code T}, so {@code one(v)} is dependent.</p>
     *
     * @throws IllegalArgumentException if no variant fits an open choice that the method tests, or if a deferred
     *         requirement fails
     */
    void propagate() {
        throwIfFailed(tryPropagate(isInGenericBody));
    }

    /**
     * Makes each open choice that exactly one variant fits, see {@link #propagate()}.
     *
     * @param skipsPossiblyDependent whether the method skips each choice that can still become dependent: after a
     *        call in the body of a generic function, but not at the end of the statement
     * @return the message of the failure, or {@code null} if no choice fails
     */
    @Nullable
    private String tryPropagate(final boolean skipsPossiblyDependent) {
        boolean changed = true;
        while (changed) {
            changed = false;
            final String failure = tryMarkDependentChoices();
            if (failure != null) {
                return failure;
            }
            for (final Choice choice : choices) {
                if (choice.isOpen() && !(skipsPossiblyDependent && canBecomeDependent(choice))) {
                    final List<IFunctionFragment> fitting = fittingVariants(choice);
                    if (fitting.isEmpty()) {
                        return NO_FITTING_VARIANT;
                    }
                    if (fitting.size() == 1) {
                        commit(choice, fitting.get(0));
                        changed = true;
                    }
                }
            }
        }
        return null;
    }

    /**
     * Throws the failure of a method that returns the message of its failure, see {@link #tryPropagate}.
     *
     * @param failure the message of the failure, or {@code null} if the method did not fail
     * @throws IllegalArgumentException if a failure is given
     */
    private static void throwIfFailed(@Nullable final String failure) {
        if (failure != null) {
            throw new IllegalArgumentException(failure);
        }
    }

    /**
     * Returns whether a later requirement of the statement can still make an open choice dependent, see
     * {@link #DEPENDENT}: whether a type argument of the choice contains an open variable whose constraint has no
     * kinds. Such a variable can still get a type that contains a type parameter, for example from an argument of a
     * later call. A variable with kinds can get only a primitive type. A literal argument gives its kinds to the type
     * argument of its parameter, so in {@code one(1)}, the choice of {@code one} cannot become dependent.
     *
     * <p>Example: in {@code func lower<T>(_ x: T) -> T { return min(max(1, 2), x) }}, {@link #propagate()} runs after
     * the call {@code max(1, 2)}. The return type has already made the result type of {@code min} the type {@code T},
     * and no variant of {@code min} gives a {@code T}. But the first type argument of {@code min} is still an open
     * variable without kinds, because the result of {@code max} is still open. So {@code propagate} skips the choice
     * of {@code min}, and the later argument {@code x} makes the call dependent.</p>
     */
    private static boolean canBecomeDependent(@Nonnull final Choice choice) {
        final List<Object> openParts = new ArrayList<>();
        choice.typeArguments.forEach(typeArgument -> addOpenParts(typeArgument, openParts));
        return openParts.stream()
                .anyMatch(part -> part instanceof Variable variable && variable.constraint.kinds() == null);
    }

    /**
     * Returns the variants that fit an open choice on trial, see {@link #wouldUnify}. The method tests only the
     * variants that fitted the choice at its last test, and it keeps the result in the choice, see
     * {@link Choice#fitting}.
     */
    @Nonnull
    private List<IFunctionFragment> fittingVariants(@Nonnull final Choice choice) {
        final ImmutableList<IFunctionFragment> fitting = choice.fitting.stream()
                .filter(variant -> wouldUnify(choice.terms(), variantTerms(choice, variant)))
                .collect(ImmutableList.toImmutableList());
        if (fitting.size() < choice.fitting.size()) {
            setFitting(choice, fitting);
        }
        return fitting;
    }

    /**
     * Sets the variants that fit a choice, see {@link Choice#fitting}. The trail records the change.
     */
    private void setFitting(@Nonnull final Choice choice, @Nonnull final ImmutableList<IFunctionFragment> fitting) {
        final ImmutableList<IFunctionFragment> previous = choice.fitting;
        remember(() -> choice.fitting = previous);
        choice.fitting = fitting;
    }

    /**
     * Chooses the variants of the open choices by the cost of the solutions of the statement, once {@link #propagate()}
     * cannot choose them. A solution of the statement is a variant for each choice and a value for each open
     * nullability that meet all requirements. Its cost has three parts, which the method compares in this order:
     * <ol>
     *     <li>the number of literals whose kind is not their default kind, see {@link #literalsOfOtherKinds()};</li>
     *     <li>the number of literals and array constructors whose type the requirements make nullable, see
     *     {@link #literalNullabilities()};</li>
     *     <li>the number of nullability differences, see {@link Nullabilities#tryCheapestCost}.</li>
     * </ol>
     * The method takes the cheapest solutions. Of these, it takes the solution that is nullable only where each other
     * one is nullable too, compared part by part. This is the rule of Swift, which ranks a literal of a type other than
     * its default type before a literal that it converts to an optional, and that before another conversion of a value
     * to an optional, with the tie-break that {@link Nullabilities#tryDecide} applies to open nullabilities.
     *
     * <p>Example: for {@code size(r: (1, 2))} with the variants {@code size<record<int, int>>},
     * {@code size<record<int, int>?>}, and {@code size<record<bigint, bigint>>}, the first two leave both literals at
     * their default kind {@code int}, and the first one is nullable nowhere.</p>
     *
     * <p>A search chooses the variants, see {@link #search}. It includes each open choice. After rule 1, which runs
     * just before, see {@link #tryPropagate}, each open choice has at least two fitting variants. The search does not
     * depend on that: for a choice that one variant fits, it makes one trial. The method first splits the
     * choices into components, see {@link #connections}, and it searches each component alone. The variants of one
     * component change neither which variants fit a choice of another component nor their costs. So the cheapest
     * solution of the statement consists of the cheapest solutions of its components. The search of two components with
     * {@code a} and {@code b} choices of two variants each tries at most {@code 2^a + 2^b} combinations, and not
     * {@code 2^(a + b)}.</p>
     *
     * <p>Example: in {@code let b: boolean? = !c} with {@code c: boolean}, each variant of {@code not} gives one
     * nullability difference. The solution with {@code not<boolean>} is nullable nowhere, so the method takes it. With
     * the variants {@code m<int?, int>} and {@code m<int, int?>}, the call {@code m(k, k)} with {@code k: int} has two
     * solutions with one nullability difference each, and each is nullable where the other one is not, so the call is
     * ambiguous.</p>
     *
     * <p>The method runs after rule 1, see {@link #tryPropagate}, which also marks each dependent choice. So the
     * variants that fit each open choice are known, see {@link Choice#fitting}, and no open choice is dependent.</p>
     *
     * @return the message of the failure, or {@code null} if each component has a solution: the failure if no solution
     *         exists, if no cheapest solution is nullable only where each other one is nullable too, or if a search
     *         needs more calls than its limit
     */
    @Nullable
    private String tryChooseByCost() {
        final List<Choice> open = choices.stream().filter(Choice::isOpen).collect(ImmutableList.toImmutableList());
        final UnionFind<Object> connections = connections(open);
        for (final List<Choice> component : connections.components(open)) {
            final Choice first = component.get(0);
            final String failure = tryChooseComponent(component, part -> connections.isConnected(first, part));
            if (failure != null) {
                return failure;
            }
        }
        return null;
    }

    /**
     * Returns the connections of the searched choices of the statement, which give the components of the statement.
     * Two choices are in one component if a sequence of connections connects them. A connection relates two parts of
     * the statement: two choices, open variables, or open nullabilities, see {@link #addOpenParts}. These are the
     * connections:
     * <ul>
     *     <li>a choice and each open part of its terms and of the terms of its pattern instances;</li>
     *     <li>the open parts of one deferred subtype requirement, of one deferred concatenation, or of one deferred
     *     token;</li>
     *     <li>the source and the target of a nullability constraint between two open nullabilities, see
     *     {@link Nullabilities#forEachOpenConstraint}.</li>
     * </ul>
     * An equation makes no connection of its own: unification made the matching parts of its two terms the same parts
     * already. A known type is no open part, so it connects nothing. So a variable that two calls share connects them,
     * but a value of a known type that two calls share does not.
     *
     * <p>Example: in {@code #record(a: ifNull(1, 0), b: ifNull(1, 0))}, each call has its own variables, so the two
     * choices are two components. In {@code ifNull(ifNull(1, 0), 0)}, a subtype requirement relates the result type of
     * the inner call to the type of the first parameter of the outer call, so the two choices are one component.</p>
     *
     * @param searched the choices, each one time
     * @return the connections, whose components contain the choices, the open variables, and the open nullabilities of
     *         the statement, see {@link UnionFind#components}
     */
    @Nonnull
    private UnionFind<Object> connections(@Nonnull final List<Choice> searched) {
        final UnionFind<Object> connections = new UnionFind<>();
        for (final Choice choice : searched) {
            final List<Object> parts = new ArrayList<>();
            parts.add(choice);
            choice.terms().forEach(term -> addOpenParts(term, parts));
            for (final PatternInstance pattern : choice.patterns.values()) {
                pattern.terms().forEach(term -> addOpenParts(term, parts));
                pattern.typeArguments().forEach(term -> addOpenParts(term, parts));
            }
            connectAll(connections, parts);
        }
        for (final DeferredSubtypeRequirement requirement : deferredRequirements) {
            final List<Object> parts = new ArrayList<>();
            addOpenParts(requirement.value(), parts);
            addOpenParts(requirement.expected(), parts);
            connectAll(connections, parts);
        }
        for (final DeferredConcatenation concatenation : deferredConcatenations) {
            final List<Object> parts = new ArrayList<>();
            addOpenParts(new VariableTerm(concatenation.result(), false), parts);
            addIfOpen(concatenation.nullability(), parts);
            for (final ConcatenationPart part : concatenation.parts()) {
                addOpenParts(part.field() == null ? Objects.requireNonNull(part.pack()) : part.field().type(), parts);
            }
            connectAll(connections, parts);
        }
        for (final DeferredTag tag : deferredTags) {
            final List<Object> parts = new ArrayList<>();
            addOpenParts(tag.union(), parts);
            addOpenParts(tag.member(), parts);
            connectAll(connections, parts);
        }
        nullabilities.forEachOpenConstraint(connections::union);
        return connections;
    }

    /**
     * Connects each part of a list with the first part of the list, see {@link #connections}.
     */
    private static void connectAll(@Nonnull final UnionFind<Object> connections, @Nonnull final List<Object> parts) {
        for (int i = 1; i < parts.size(); i++) {
            connections.union(parts.get(0), parts.get(i));
        }
    }

    /**
     * Returns the value of the nullability of each part of the types of a variant, in order, see
     * {@link #addNullabilityValues}: {@code true} for "nullable".
     */
    @Nonnull
    private static List<Boolean> nullabilityValues(@Nonnull final List<IType> types) {
        final List<Boolean> values = new ArrayList<>();
        types.forEach(type -> addNullabilityValues(type, values));
        return values;
    }

    /**
     * Adds the value of the nullability of each part of a type to a list: first the nullability of the type itself,
     * then those of its parts, in order. A stream type and a meta type have no nullability of their own.
     */
    private static void addNullabilityValues(@Nonnull final IType type, @Nonnull final List<Boolean> values) {
        if (type instanceof IArrayType arrayType) {
            values.add(type.isNullable());
            addNullabilityValues(arrayType.elementType(), values);
        } else if (type instanceof IRecordType recordType) {
            values.add(type.isNullable());
            recordType.fields().forEach(field -> addNullabilityValues(field.type(), values));
        } else if (type instanceof IFunctionType functionType) {
            values.add(type.isNullable());
            functionType.parameterTypes().forEach(parameterType -> addNullabilityValues(parameterType, values));
            addNullabilityValues(functionType.resultType(), values);
        } else if (type instanceof IStreamType streamType) {
            addNullabilityValues(streamType.elementType(), values);
        } else if (type instanceof IMetaType metaType) {
            addNullabilityValues(metaType.type(), values);
        } else if (type instanceof ITagType || type instanceof ITagsType) {
            // a token type has no nullability of its own, as a meta type
            IGenericType.parts(type).forEach(part -> addNullabilityValues(part, values));
        } else {
            values.add(type.isNullable());
        }
    }

    /**
     * Returns the shapes of types, see {@link #shapeOf}.
     */
    @Nonnull
    private static List<IType> shapesOf(@Nonnull final List<IType> types) {
        return types.stream().map(TypeInference::shapeOf).collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the shape of a type: the type with each part not nullable.
     */
    @Nonnull
    private static IType shapeOf(@Nonnull final IType type) {
        if (type instanceof IArrayType arrayType) {
            return new IArrayType(false, shapeOf(arrayType.elementType()));
        }
        if (type instanceof IRecordType recordType) {
            return new IRecordType(false, recordType.fields()
                    .stream()
                    .map(field -> new IRecordType.Field(shapeOf(field.type()), field.name(), field.number()))
                    .collect(ImmutableList.toImmutableList()));
        }
        if (type instanceof IFunctionType functionType) {
            return new IFunctionType(false, shapesOf(functionType.parameterTypes()),
                    shapeOf(functionType.resultType()));
        }
        if (type instanceof IStreamType streamType) {
            return new IStreamType(shapeOf(streamType.elementType()));
        }
        if (type instanceof IMetaType metaType) {
            return new IMetaType(shapeOf(metaType.type()));
        }
        if (type instanceof ITagType tagType) {
            return new ITagType(shapeOf(tagType.union()), shapeOf(tagType.member()));
        }
        if (type instanceof ITagsType tagsType) {
            return new ITagsType(shapeOf(tagsType.union()), shapeOf(tagsType.subUnion()));
        }
        return type.withNullability(false);
    }

    /**
     * Searches the combinations of variants for the choices of one component, see {@link #connections}, and commits
     * the variants of the cheapest solution that is nullable only where each other cheapest solution is nullable too.
     * The variants of the solutions decide this comparison. If the variants of one solution are nullable only where
     * those of another solution are, then the values that {@link Nullabilities#tryDecide} gives the open nullabilities
     * of the first solution are nullable only where those of the other solution are nullable too. The argument is the
     * one of {@link Nullabilities#tryDecide}: the values that are nullable only where the values of both solutions are
     * nullable meet the requirements of the first solution, and they are cheapest for it, so they are its values.
     *
     * <p>The cost of a solution of the component counts only the parts of the component. It is the cost of the
     * statement less the cost of the parts outside the component. No trial of the search changes a part outside the
     * component, because no connection relates such a part to the component. So the method computes the cost of the
     * parts outside the component one time, before the search: the cost of the statement less the cost of the
     * component at that time, see {@link #tryComponentCost}.</p>
     *
     * @param searched the open choices of the component, in order
     * @param isPart returns whether an open variable or the representative of an open nullability is a part of
     *        the component
     * @return the message of the failure, or {@code null} if the method commits a variant to each choice: the failure
     *         if no combination of variants fits, if no cheapest combination is nullable only where each other cheapest
     *         combination is nullable too, or if a search needs more calls than its limit
     */
    @Nullable
    private String tryChooseComponent(@Nonnull final List<Choice> searched, @Nonnull final Predicate<Object> isPart) {
        final Optional<SolutionCost> statement = tryStatementCost();
        final Optional<SolutionCost> component = tryComponentCost(isPart);
        if (statement.isEmpty() || component.isEmpty()) {
            return searchLimit();
        }
        final CheapestSolutions cheapest = new CheapestSolutions();
        searchCalls = 0;
        final String failure = search(searched, 0, new IFunctionFragment[searched.size()],
                statement.get().minus(component.get()), cheapest);
        if (failure != null) {
            return failure;
        }
        if (cheapest.solutions.isEmpty()) {
            return NO_FITTING_VARIANT;
        }
        for (final Solution solution : cheapest.solutions) {
            if (cheapest.solutions.stream().allMatch(other -> isNullableOnlyWhere(solution, other))) {
                for (int i = 0; i < searched.size(); i++) {
                    commit(searched.get(i), solution.variants().get(i));
                }
                return null;
            }
        }
        return AMBIGUOUS_VARIANT;
    }

    /**
     * Tries each variant of the choice at an index on trial, together with the variants that the search tries for the
     * choices before it, and records the cheapest complete combinations, see {@link #tryChooseByCost()}. The cost of
     * the current requirements is a lower bound of the cost of each combination that the search can still complete:
     * more requirements cannot decrease the number of literals of another kind, see {@link #literalsOfOtherKinds()},
     * and they cannot decrease the cost of the nullabilities, see {@link Nullabilities#tryCheapestCost}. So
     * the search does not continue a combination whose lower bound exceeds the cost of the cheapest combination so far,
     * compared first by the literals of another kind, then by the nullable literals, and then by the nullability
     * differences. It keeps the combinations of equal cost, which {@link #tryChooseComponent} compares. For each
     * choice, it tries the variants that fitted the choice at its last test, see {@link Choice#fitting}. Each variant
     * that fits is among them, and the trial of a variant that does not fit fails.
     * The number of combinations that the search tries can grow exponentially with the number of choices of a
     * component, see {@link #connections}. The search counts the calls of this method, and it fails when their number
     * exceeds the limit of the inference, see {@link FrlIrOptions#maxVariantSearchNodes()}. The count starts at 0 for
     * each component.
     *
     * @param outside the cost of the parts of the statement outside the component, see {@link #tryChooseComponent}
     * @return the message of the failure if the search of the variants or of the nullabilities needs more calls than
     *         its limit, or {@code null}
     */
    @Nullable
    private String search(@Nonnull final List<Choice> searched, final int index,
                          @Nonnull final IFunctionFragment[] current,
                          @Nonnull final SolutionCost outside, @Nonnull final CheapestSolutions cheapest) {
        searchCalls++;
        final Optional<SolutionCost> statement = tryStatementCost();
        if (searchCalls > maxSearchCalls || statement.isEmpty()) {
            return searchLimit();
        }
        final SolutionCost cost = statement.get().minus(outside);
        final int order = cheapest.compare(cost);
        if (order > 0) {
            return null;
        }
        if (index == searched.size()) {
            final Optional<List<List<IType>>> types = trySolutionTypes(searched, current);
            if (types.isEmpty()) {
                return searchLimit();
            }
            if (order < 0) {
                cheapest.cost = cost;
                cheapest.solutions.clear();
            }
            cheapest.solutions.add(new Solution(ImmutableList.copyOf(current), types.get()));
            return null;
        }
        final Choice choice = searched.get(index);
        for (final IFunctionFragment variant : choice.fitting) {
            final String failure = onTrial(() -> {
                if (!unifyAll(choice.terms(), variantTerms(choice, variant)) || checkDeferredRequirements() != null) {
                    // the variant does not fit together with the variants before it
                    return null;
                }
                current[index] = variant;
                return search(searched, index + 1, current, outside, cheapest);
            });
            if (failure != null) {
                return failure;
            }
        }
        return null;
    }

    /**
     * Returns the message of the failure if a search of the variants or of the nullabilities of a component needs more
     * calls than the limit of the inference, see {@link FrlIrOptions#maxVariantSearchNodes()}. Both searches have the
     * same limit.
     */
    @Nonnull
    private String searchLimit() {
        return SEARCH_LIMIT_START + maxSearchCalls + SEARCH_LIMIT_END;
    }

    /**
     * Returns the cost of the current requirements of the statement, see {@link #tryChooseByCost()}: the literals of
     * another kind, the nullable literals, and the fewest nullability differences.
     *
     * @return the cost, or empty if the search of the nullabilities of a component needs more calls than the limit of
     *         the inference
     */
    @Nonnull
    private Optional<SolutionCost> tryStatementCost() {
        return nullabilities.tryCheapestCost(literalNullabilities())
                .map(cost -> new SolutionCost(literalsOfOtherKinds(), cost));
    }

    /**
     * Returns the cost of the parts of a component before its search, see {@link #tryChooseComponent}: the
     * literals whose type is an open variable of the component and whose kind is not their default kind, see
     * {@link #literalsOfOtherKinds()}, no nullable literal, and the fewest nullability differences of the open
     * nullabilities of the component. Before the search, each nullability of the component is open. So no literal of
     * the component has a nullable type yet, and no difference between two decided nullabilities belongs to the
     * component.
     *
     * @param isPart returns whether an open variable or the representative of an open nullability is a part of
     *        the component
     * @return the cost, or empty if the search of the nullabilities of a component needs more calls than the limit of
     *         the inference
     */
    @Nonnull
    private Optional<SolutionCost> tryComponentCost(@Nonnull final Predicate<Object> isPart) {
        int literalCount = 0;
        for (final InferredLiteral literal : literals) {
            if (prune(new VariableTerm(literal.variable(), false)) instanceof VariableTerm variableTerm
                    && isPart.test(variableTerm.variable())
                    && !kindOf(literal.variable()).equals(Optional.of(literal.defaultKind()))) {
                literalCount++;
            }
        }
        final OptionalInt differences = nullabilities.tryCheapestOpenDifferences(isPart::test);
        return differences.isPresent()
                ? Optional.of(new SolutionCost(literalCount, new Nullabilities.Cost(0, differences.getAsInt())))
                : Optional.empty();
    }

    /**
     * Returns whether each variant of one combination has the shape of the variant of another combination for the same
     * choice, and is nullable only where that variant is nullable, part by part.
     */
    private static boolean isNullableOnlyWhere(@Nonnull final Solution solution, @Nonnull final Solution other) {
        for (int i = 0; i < solution.types().size(); i++) {
            final List<IType> types = solution.types().get(i);
            final List<IType> otherTypes = other.types().get(i);
            if (types == null || otherTypes == null) {
                // a type that the search cannot resolve is not comparable
                return false;
            }
            if (!shapesOf(types).equals(shapesOf(otherTypes))) {
                return false;
            }
            final List<Boolean> values = nullabilityValues(types);
            final List<Boolean> otherValues = nullabilityValues(otherTypes);
            for (int part = 0; part < values.size(); part++) {
                if (values.get(part) && !otherValues.get(part)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Returns the types of the key and of the result type of each searched choice in a complete combination of
     * variants of the search, for the comparison of {@link #isNullableOnlyWhere}. For a concrete key, these are the
     * types of the variant. For a pattern key, they are the types that the terms of the choice resolve to, once the
     * literals have their default types and {@link Nullabilities#tryDecide} has decided the open nullabilities, as at
     * the end of {@link #solve()}. The method does both on trial, so it changes nothing.
     *
     * @param searched the searched choices, in order
     * @param variants the variant of each of these choices, in the same order
     * @return the types of each choice, in the same order, with {@code null} for a choice whose terms do not resolve;
     *         or empty if the search of the nullabilities of a component needs more calls than the limit of the
     *         inference
     */
    @Nonnull
    private Optional<List<List<IType>>> trySolutionTypes(@Nonnull final List<Choice> searched,
                                                         @Nonnull final IFunctionFragment[] variants) {
        final boolean hasPattern = Arrays.stream(variants).anyMatch(variant -> !variant.typeParameters().isEmpty());
        if (!hasPattern) {
            return Optional.of(Arrays.stream(variants)
                    .map(TypeInference::variantTypes)
                    .collect(ImmutableList.toImmutableList()));
        }
        return onTrial(() -> {
            bindDefaultTypesOfLiterals();
            if (!nullabilities.tryDecide()) {
                return Optional.empty();
            }
            final List<List<IType>> types = new ArrayList<>(searched.size());
            for (int i = 0; i < searched.size(); i++) {
                types.add(variants[i].typeParameters().isEmpty()
                        ? variantTypes(variants[i])
                        : tryResolveAll(searched.get(i).terms()).orElse(null));
            }
            return Optional.of(types);
        });
    }

    /**
     * Returns the types that terms resolve to, or empty if one of them contains an open variable, see
     * {@link #tryResolve}.
     */
    @Nonnull
    private static Optional<List<IType>> tryResolveAll(@Nonnull final List<Term> terms) {
        final ImmutableList.Builder<IType> types = ImmutableList.builder();
        for (final Term term : terms) {
            final Optional<IType> type = tryResolve(term);
            if (type.isEmpty()) {
                return Optional.empty();
            }
            types.add(type.get());
        }
        return Optional.of(types.build());
    }

    /**
     * Binds the terms of a choice to the types of a variant, which a trial unification found to fit, and records the
     * variant as the choice. The deferred concatenations of the pattern instances of the other variants are removed,
     * see {@link #dropConcatenationsOfOtherVariants}.
     */
    private void commit(@Nonnull final Choice choice, @Nonnull final IFunctionFragment variant) {
        final List<Term> terms = choice.terms();
        final List<Term> types = variantTerms(choice, variant);
        for (int i = 0; i < terms.size(); i++) {
            // the trial unification of the same terms succeeded
            unify(terms.get(i), types.get(i), NO_FITTING_VARIANT);
        }
        setChosen(choice, variant);
        dropConcatenationsOfOtherVariants(choice, variant);
    }

    /**
     * Records the variant of a choice, see {@link #commit}. The trail records the change.
     */
    private void setChosen(@Nonnull final Choice choice, @Nonnull final IFunctionFragment variant) {
        final IFunctionFragment previous = choice.chosen;
        remember(() -> choice.chosen = previous);
        choice.chosen = variant;
    }

    /**
     * Marks a choice as dependent, see {@link #tryMarkDependentChoices}. The trail records the change.
     */
    private void setDependent(@Nonnull final Choice choice) {
        remember(() -> choice.isDependent = false);
        choice.isDependent = true;
    }

    /**
     * Removes the deferred concatenations of the pattern instances of the variants that a choice does not take, see
     * {@link #patternInstance}: for a choice that takes a variant, those of the other variants, and for a dependent
     * choice, those of all variants. Only a choice that takes a variant binds the variables of the pattern instance of
     * that variant. So the packs of the other pattern instances get no fields, and their concatenations would stay
     * deferred to the end of the statement, where a deferred concatenation is an error, see
     * {@link #CONCATENATION_OPEN}. The trail records each removal, so that a trial can undo it.
     *
     * <p>Example: the block of {@code overloaded func flatten<A>(_ x: A)} has the variants
     * {@code variant<each F> <record<record<repeat each F>>> -> record<repeat each F>} and
     * {@code variant<each F, each G> <record<record<repeat each F>, record<repeat each G>>>
     * -> record<repeat each F, repeat each G>}. A call with a record of one record takes the first variant, and the
     * concatenation of {@code vF} and {@code vG} of the pattern instance of the second variant is removed.</p>
     *
     * @param taken the variant that the choice takes, or {@code null} for a dependent choice
     */
    private void dropConcatenationsOfOtherVariants(@Nonnull final Choice choice,
                                                   @Nullable final IFunctionFragment taken) {
        choice.patterns.forEach((variant, pattern) -> {
            if (!variant.equals(taken)) {
                pattern.concatenations().forEach(this::dropConcatenation);
            }
        });
    }

    /**
     * Removes a concatenation from the deferred concatenations if it is there still, and records the removal on the
     * trail. A concatenation whose packs have fields is not there any more, see {@link #checkDeferredConcatenations}.
     */
    private void dropConcatenation(@Nonnull final DeferredConcatenation concatenation) {
        final int index = deferredConcatenations.indexOf(concatenation);
        if (index >= 0) {
            deferredConcatenations.remove(index);
        }
    }

    /**
     * Returns the terms of the key and of the result type of a variant for a choice, in the order of
     * {@link Choice#terms()}. For a concrete key, these are the types of the variant. For a pattern key, they contain
     * the variables that the choice has for the type parameters of the variant, see {@link #patternInstance}.
     */
    @Nonnull
    private static List<Term> variantTerms(@Nonnull final Choice choice, @Nonnull final IFunctionFragment variant) {
        final PatternInstance pattern = choice.patterns.get(variant);
        if (pattern != null) {
            return pattern.terms();
        }
        return variantTypes(variant).stream().<Term>map(Known::new).collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the types of the key and the result type of a variant, in the order of {@link Choice#terms()}.
     */
    @Nonnull
    private static List<IType> variantTypes(@Nonnull final IFunctionFragment variant) {
        // only variants are candidates of a choice
        return ImmutableList.<IType>builder()
                .addAll(variant.variant().orElseThrow().typeArguments())
                .add(variant.resultType())
                .build();
    }

    /**
     * Returns whether each pair of terms can denote the same type, all pairs at once. The method unifies the pairs
     * on trial, and it then undoes every change, so it binds no variable and decides no nullability, also if the
     * unification fails.
     */
    private boolean wouldUnify(@Nonnull final List<Term> firsts, @Nonnull final List<Term> seconds) {
        // a binding can make a deferred subtype requirement fail
        return onTrial(() -> unifyAll(firsts, seconds) && checkDeferredRequirements() == null);
    }

    /**
     * Unifies each pair of terms, see {@link #tryUnify}, until a pair fails.
     *
     * @return whether all pairs unify
     */
    private boolean unifyAll(@Nonnull final List<Term> firsts, @Nonnull final List<Term> seconds) {
        for (int i = 0; i < firsts.size(); i++) {
            if (!tryUnify(firsts.get(i), seconds.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Runs an action on a trial, and then undoes each change of the action, also if the action throws, see
     * {@link #startTrial}.
     *
     * @param action the action
     * @param <T> the type of the result of the action
     * @return the result of the action
     */
    private <T> T onTrial(@Nonnull final Supplier<T> action) {
        final int mark = startTrial();
        try {
            return action.get();
        } finally {
            undoTrial(mark);
        }
    }

    /**
     * Runs an action on a trial. The method keeps the changes of the action if the action returns {@code true}, and it
     * undoes them otherwise, also if the action throws, see {@link #startTrial}. If an enclosing trial is running, it
     * can still undo the kept changes.
     *
     * @param action the action
     * @return the result of the action
     */
    private boolean keepIfTrue(@Nonnull final BooleanSupplier action) {
        final int mark = startTrial();
        boolean isKept = false;
        try {
            isKept = action.getAsBoolean();
            return isKept;
        } finally {
            if (isKept) {
                endTrialKeepingChanges();
            } else {
                undoTrial(mark);
            }
        }
    }

    /**
     * Starts a trial: from now on, the inference records an action that undoes each change, see {@link #remember}.
     *
     * @return the mark of the trial: the number of recorded actions before it
     */
    private int startTrial() {
        if (trialDepth++ == 0) {
            trail = new ArrayList<>();
        }
        return Objects.requireNonNull(trail).size();
    }

    /**
     * Ends a trial: undoes each change after the mark of the trial, the latest first, see {@link #startTrial}.
     */
    private void undoTrial(final int mark) {
        final List<Runnable> changes = Objects.requireNonNull(trail);
        for (int i = changes.size() - 1; i >= mark; i--) {
            changes.remove(i).run();
        }
        if (--trialDepth == 0) {
            trail = null;
        }
    }

    /**
     * Ends a trial and keeps its changes, see {@link #startTrial}. If an enclosing trial is running, it can still undo
     * them, because their actions stay on the trail.
     */
    private void endTrialKeepingChanges() {
        if (--trialDepth == 0) {
            trail = null;
        }
    }

    /**
     * Gives each open variable of this inference that has a default type its default type, as {@link #solve()} does at
     * its end, but without the checks of the deferred subtype requirements, so that {@link #trySolutionTypes} can
     * resolve the terms of a solution.
     */
    private void bindDefaultTypesOfLiterals() {
        for (final Variable variable : variables) {
            if (variable.binding == null) {
                variable.constraint.defaultType().ifPresent(type -> setBinding(variable, type));
            }
        }
    }

    /**
     * Requires two terms to denote the same type. The method binds open variables of the two terms where
     * necessary, and it makes the matching nullabilities of the two terms equal. It changes only variables and
     * nullabilities, and it binds each variable one time at most. One call can bind several variables. Example: the
     * equation {@code (vA, vB) -> vC = (int, vD) -> [string]} gives {@code vA := int}, {@code vB := vD}, and
     * {@code vC := [string]}.
     *
     * <p>If the equation fails, the method does not undo the bindings that it made before the failure. The exception
     * then stops the parse, so no code uses that state.</p>
     *
     * <p>The method can bind each variable in the two terms, also a variable of another inference. So the visitor
     * gives it only terms of the current inference and copies of resolved types.</p>
     *
     * @param first a term
     * @param second another term
     * @param message the message of the exception if the two cannot be the same type
     * @throws IllegalArgumentException if the two terms cannot denote the same type
     */
    void unify(@Nonnull final Term first, @Nonnull final Term second, @Nonnull final String message) {
        if (!tryUnify(first, second)) {
            throw new IllegalArgumentException(message);
        }
        checkDeferredRequirementsOrThrow();
    }

    /**
     * Requires the type of a value to be a subtype of an expected type, see {@link IType#isSubtypeOf}. The two types
     * have the same shape, which the method unifies as {@link #unify} does. For each pair of matching nullabilities,
     * it adds a nullability constraint: if the nullability of the value is "nullable", then the nullability of the
     * expected type is "nullable". The direction is reversed for the parameters of a function type, and the type of a
     * meta type gets an equation. If one of the two terms is an open variable, the method binds it to the shape of the
     * other term, with new open nullabilities. If both terms are open variables, the method defers the requirement
     * until one of the two variables is bound.
     *
     * <p>Example: with {@code k: int}, the call {@code id(k)} with {@code id<T>(x: T) -> T} requires the type of the
     * argument to be a subtype of the type of the parameter. So {@code vT} gets the shape {@code int} with an open
     * nullability, and the nullability constraint from the nullability of {@code k} to it is met for both values.
     * {@link #solve()} then decides it as "not nullable", which gives no nullability difference.</p>
     *
     * @param value the term of the type of the value
     * @param expected the term of the expected type
     * @param message the message of the exception if the type of the value cannot be a subtype of the expected type
     * @throws IllegalArgumentException if the type of the value cannot be a subtype of the expected type
     */
    void requireSubtype(@Nonnull final Term value, @Nonnull final Term expected, @Nonnull final String message) {
        if (!tryRequireSubtype(value, expected, message)) {
            throw new IllegalArgumentException(message);
        }
        checkDeferredRequirementsOrThrow();
    }

    /**
     * Makes the open choices of variants, gives a default type to each open variable whose constraint has a default
     * type, see {@link #DEFAULT_KINDS}, and decides the open nullabilities. Only the constraints of number, string, and
     * boolean literals have a default type, which is not nullable unless the constraint requires that. The visitor
     * calls this method after the statement stated all of its requirements, and before the builders resolve the
     * terms. The method can run more than one time, and each call changes only the variables and the nullabilities
     * that are open at that time. A for loop with its own inference uses this, because it must know the type of its
     * variable before it infers its body.
     *
     * <p>The choices that exactly one variant fits come first, see {@link #propagate()}. Then the cost of the solutions
     * of the statement decides the other choices: first the number of literals whose kind is not their default kind,
     * then the number of literals that the requirements make nullable, then the number of nullability differences, see
     * {@link #tryChooseByCost()}. First, the method tries the trial with default kinds: a trial in which each literal
     * whose type is still open has its default kind, see {@link #solveWithDefaultKinds()}.
     * If the trial gives a solution, no other solution has fewer literals of another kind, and the method keeps it.
     * Otherwise, the search of {@link #tryChooseByCost()} compares all solutions. Example: in
     * {@code explode([1, 4, 2]).filter { x in x < 3 }}, the variants {@code lt<int, int>}, {@code lt<bigint, int>},
     * {@code lt<float, int>}, and {@code lt<double, int>} fit. Only {@code lt<int, int>} leaves each literal at its
     * default kind, so the trial with default kinds chooses it. If another call of the statement accepts only a
     * {@code bigint} for the elements, the trial has no solution, and the search chooses {@code lt<bigint, int>}, which
     * leaves {@code 3} at its default kind.</p>
     *
     * <p>A literal of its default kind can be nullable, as in Swift, where a literal of its default type converts to an
     * optional: in {@code b + 1} with {@code b: bigint} and the variants {@code add<bigint, bigint>} and
     * {@code add<bigint, int?>}, the literal is an {@code int?} with the second variant and a {@code bigint} with the
     * first one. The literal of another kind counts first, so the method chooses the second variant. The Swift compiler
     * does the same: with {@code f(_: Int64)} and {@code f(_: Int?)}, {@code f(1)} takes the second.</p>
     *
     * <p>At the end, each open variable of a literal gets its default type, and {@link Nullabilities#tryDecide} decides
     * all other open nullabilities.</p>
     *
     * <p>Example: in {@code let x = 42}, no requirement fixes the variable of {@code 42}, so this method binds it to
     * {@code int}. In {@code let x = null}, the variable of {@code null} has no default type. It stays open, and
     * {@link #resolve} fails.</p>
     *
     * @throws IllegalArgumentException if no variant fits a choice, if more than one of the cheapest solutions remains
     *         for a choice, or if the search exceeds its limit
     */
    void solve() {
        throwIfFailed(trySolve());
    }

    /**
     * Solves the statement, see {@link #solve()}.
     *
     * @return the message of the failure, or {@code null} if the statement has a solution
     */
    @Nullable
    private String trySolve() {
        // the statement ends, so no later requirement can make a choice dependent
        final String failure = tryPropagate(false);
        if (failure != null) {
            return failure;
        }
        // rule 1 reached its fixpoint, and the trial with default kinds undoes its changes if it fails; so without a
        // solution of that trial, only the open parts are left to decide
        return solveWithDefaultKinds() ? null : tryDecideOpenParts();
    }

    /**
     * The trial with default kinds of {@link #solve()}: solves the statement on a trial in which each literal whose
     * type is still open has its default kind, see {@link #bindDefaultKindsOfLiterals()}. If the trial gives a
     * solution, the method keeps its changes, because no solution has fewer literals of another kind. Otherwise, it
     * undoes them. The trial fails if a requirement needs a literal of another kind, as in {@code big(pass(1))} with
     * variants of {@code big} only for {@code bigint} and {@code bigint?}, where {@code 1} must be a {@code bigint}.
     * Each other failure, such as an ambiguity, also occurs in the search over all solutions, which reports it. On the
     * trial, rule 1 runs again, because the default kinds can leave one variant for a choice.
     *
     * @return whether the trial gave the solution of the statement
     */
    private boolean solveWithDefaultKinds() {
        return keepIfTrue(() -> bindDefaultKindsOfLiterals() && checkDeferredRequirements() == null
                && tryPropagate(false) == null && tryDecideOpenParts() == null);
    }

    /**
     * Binds the variable of each literal whose type is still open to its default kind, with an open nullability, for
     * the trial with default kinds, see {@link #solveWithDefaultKinds()}. The nullability stays open, because a literal
     * of its default kind can be nullable: with the variant {@code add<bigint, int?>}, the literal in {@code b + 1} is
     * an {@code int?}. The default type that {@link #solve()} gives at its end is not nullable instead.
     *
     * @return {@code false} if a literal cannot have its default kind, as in {@code [1, 2.5]}, whose elements cannot be
     *         ints
     */
    private boolean bindDefaultKindsOfLiterals() {
        final List<InferredLiteral> openLiterals = literals.stream()
                .filter(literal -> prune(new VariableTerm(literal.variable(), false)) instanceof VariableTerm)
                .collect(ImmutableList.toImmutableList());
        for (final InferredLiteral literal : openLiterals) {
            if (prune(new VariableTerm(literal.variable(), false)) instanceof VariableTerm variableTerm
                    && !bindToShape(variableTerm, new Known(new IPrimitiveType(literal.defaultKind(), false)))) {
                return false;
            }
        }
        // literals can share a variable, so the default kind of one literal can be another kind for another literal
        return openLiterals.stream()
                .allMatch(literal -> kindOf(literal.variable()).equals(Optional.of(literal.defaultKind())));
    }

    /**
     * Decides the open parts of the statement once rule 1 reached its fixpoint, see {@link #solve()}: the open choices
     * by the cost of the solutions, see {@link #tryChooseByCost()}, each open variable that has a default type by that
     * type, and the open nullabilities, see {@link Nullabilities#tryDecide}. The method runs on the trial with default
     * kinds, and without a trial if that trial gives no solution.
     *
     * @return the message of the failure, or {@code null} if the statement has a solution
     */
    @Nullable
    private String tryDecideOpenParts() {
        final String failure = tryChooseByCost();
        if (failure != null) {
            return failure;
        }
        // the check of a deferred subtype requirement can make new variables, so the loop reads the list by its index
        int index = 0;
        while (index < variables.size()) {
            final Variable variable = variables.get(index++);
            final Optional<Term> defaultType = variable.constraint.defaultType();
            if (variable.binding == null && defaultType.isPresent()) {
                setBinding(variable, defaultType.get());
                final DeferredSubtypeRequirement failed = checkDeferredRequirements();
                if (failed != null) {
                    return failed.message();
                }
            }
        }
        if (!deferredConcatenations.isEmpty()) {
            return CONCATENATION_OPEN;
        }
        if (!deferredTags.isEmpty()) {
            return TAG_UNION_OPEN;
        }
        return nullabilities.tryDecide() ? null : searchLimit();
    }

    /**
     * Returns the number of literals of the statement whose kind is not their default kind: the first part of the cost
     * of a solution, see {@link #tryChooseByCost()}. A literal whose variable is still open gets the default type of
     * the constraint of the variable at the end of {@link #solve()}, so the method takes that default kind as its kind.
     * Each literal counts, also if literals share a variable, as in Swift: with the element type {@code bigint},
     * {@code [1, 4, 2]} has three literals of another kind.
     *
     * <p>More requirements cannot decrease the number, so it is a lower bound for {@link #search}. A requirement can
     * bind an open variable, or it can remove kinds from its constraint. Each kind that comes before the default kind
     * of a literal in {@link #DEFAULT_KINDS} is not a kind of the literal. So if the constraint of a variable permits
     * the default kind of a literal, that kind is also the default kind of the constraint. If the constraint does not
     * permit it, no binding can give the literal its default kind.</p>
     */
    private int literalsOfOtherKinds() {
        int count = 0;
        for (final InferredLiteral literal : literals) {
            if (!kindOf(literal.variable()).equals(Optional.of(literal.defaultKind()))) {
                count++;
            }
        }
        return count;
    }

    /**
     * Returns the kind of the type of a variable: the kind of its primitive type if it has one, or the default kind of
     * its constraint if it is still open, see {@link #defaultKind}. The result is empty if the variable denotes a type
     * that is not primitive, or if it is open and its constraint has no default kind.
     */
    @Nonnull
    private static Optional<IPrimitiveType.Kind> kindOf(@Nonnull final Variable variable) {
        final Term pruned = prune(new VariableTerm(variable, false));
        if (pruned instanceof VariableTerm variableTerm) {
            return defaultKind(variableTerm.variable().constraint);
        }
        final IType type;
        if (pruned instanceof Known known) {
            type = known.type();
        } else if (pruned instanceof LeafTerm leafTerm) {
            type = leafTerm.type();
        } else {
            return Optional.empty();
        }
        return type instanceof IPrimitiveType primitiveType ? Optional.of(primitiveType.kind()) : Optional.empty();
    }

    /**
     * Returns the default kind of a constraint: the first kind in {@link #DEFAULT_KINDS} that it permits. The result is
     * empty if the constraint permits no such kind, as the constraint of {@code null}, which permits each nullable
     * type, but no kind in particular.
     */
    @Nonnull
    private static Optional<IPrimitiveType.Kind> defaultKind(@Nonnull final Constraint constraint) {
        final ImmutableSet<IPrimitiveType.Kind> kinds = constraint.kinds();
        if (kinds == null) {
            return Optional.empty();
        }
        return DEFAULT_KINDS.stream().filter(kinds::contains).findFirst();
    }

    /**
     * Returns the type that a term denotes. The method follows the bindings of the variables in the term, it reads
     * the values of its nullabilities, and it converts the result to an {@link IType}. Call it only after
     * {@link #solve()} ran for the inference of these variables. Example: if {@code vX := vP2} and
     * {@code vP2 := bigint}, the term {@code (vX) -> vX} resolves to {@code (bigint) -> bigint}.
     *
     * @param term the term
     * @return the type of the term
     * @throws IllegalArgumentException if a variable in the term is still open, as for {@code let x = null}
     */
    @Nonnull
    static IType resolve(@Nonnull final Term term) {
        // an open variable: no requirement of the statement determines it, and it has no default
        return tryResolve(term).orElseThrow(() -> new IllegalArgumentException("the type cannot be inferred"));
    }

    /**
     * Returns the type that a term denotes, see {@link #resolve}, or empty if the term contains an open variable.
     *
     * @param term the term
     * @return the type, or empty if the term contains an open variable
     */
    @Nonnull
    static Optional<IType> tryResolve(@Nonnull final Term term) {
        final List<Object> openParts = new ArrayList<>();
        addOpenParts(term, openParts);
        return openParts.stream().anyMatch(Variable.class::isInstance) ? Optional.empty() : Optional.of(typeOf(term));
    }

    /**
     * Returns the type that a term without open variables denotes, see {@link #tryResolve}.
     */
    @Nonnull
    private static IType typeOf(@Nonnull final Term term) {
        final Term pruned = prune(term);
        if (pruned instanceof Known known) {
            return known.type();
        }
        if (pruned instanceof LeafTerm leafTerm) {
            return leafTerm.type().withNullability(Nullabilities.isNullable(leafTerm.nullability()));
        }
        if (pruned instanceof ArrayTerm arrayTerm) {
            return new IArrayType(Nullabilities.isNullable(arrayTerm.nullability()), typeOf(arrayTerm.elementType()));
        }
        if (pruned instanceof RecordTerm recordTerm) {
            return new IRecordType(Nullabilities.isNullable(recordTerm.nullability()), recordTerm.fields()
                    .stream()
                    .map(field -> new IRecordType.Field(typeOf(field.type()), field.name(), field.number()))
                    .collect(ImmutableList.toImmutableList()));
        }
        if (pruned instanceof FunctionTerm functionTerm) {
            return new IFunctionType(Nullabilities.isNullable(functionTerm.nullability()), functionTerm.parameterTypes()
                    .stream()
                    .map(TypeInference::typeOf)
                    .collect(ImmutableList.toImmutableList()), typeOf(functionTerm.resultType()));
        }
        if (pruned instanceof StreamTerm streamTerm) {
            return new IStreamType(typeOf(streamTerm.elementType()));
        }
        if (pruned instanceof MetaTerm metaTerm) {
            return new IMetaType(typeOf(metaTerm.type()));
        }
        if (pruned instanceof TagTerm tagTerm) {
            return tagTerm.isTags()
                    ? new ITagsType(typeOf(tagTerm.union()), typeOf(tagTerm.member()))
                    : new ITagType(typeOf(tagTerm.union()), typeOf(tagTerm.member()));
        }
        // tryResolve checked that the term contains no open variable
        throw new IllegalStateException("an open variable has no type");
    }

    /**
     * Returns the ordinal of the field with the given name in the record that a term denotes. Example: in
     * {@code record<id: bigint, name: string?>}, the field {@code name} has the ordinal 1.
     *
     * @param record the term of the record, which must denote a record structure, see {@link #recordFields}
     * @param name the name of the field
     * @return the ordinal of the field, its position in the record type
     * @throws IllegalArgumentException if the term does not denote a record that is not nullable, or if the record
     *         has no field of this name
     */
    int fieldOrdinal(@Nonnull final Term record, @Nonnull final String name) {
        // a dependent record has no known fields, see DEPENDENT: its field has no ordinal, and the dependent type
        return isDependent(record) ? -1 : ordinalOf(recordFields(record), name);
    }

    /**
     * Returns the ordinal of the field of the given name in the nullable record that a term denotes, the record of
     * a nullable field access, {@code x?.name}, see {@link #nullableFieldType}.
     *
     * @param record the term of the record, which must denote a nullable record type
     * @param name the name of the field
     * @return the position of the field in the record type
     * @throws IllegalArgumentException if the term does not denote a nullable record, or if the record has no field
     *         of this name
     */
    int nullableFieldOrdinal(@Nonnull final Term record, @Nonnull final String name) {
        return isDependent(record) ? -1 : ordinalOf(nullableRecordFields(record), name);
    }

    private static int ordinalOf(@Nonnull final List<FieldTerm> fields, @Nonnull final String name) {
        for (int i = 0; i < fields.size(); i++) {
            if (fields.get(i).name().equals(Optional.of(name))) {
                return i;
            }
        }
        throw new IllegalArgumentException(NO_SUCH_FIELD);
    }

    /**
     * Returns the term of the type of the field at an ordinal of the record that a term denotes. The term of the
     * field can still contain variables. Example: if the record has the term {@code record<a: vT, b: int>}, the field
     * at ordinal 0 has the term {@code vT}, and a later requirement of the statement can bind {@code vT}.
     *
     * @param record the term of the record, which must denote a record structure, see {@link #recordFields}
     * @param ordinal the position of the field in the record type, starting at 0
     * @return the term of the type of the field
     * @throws IllegalArgumentException if the term does not denote a record that is not nullable, or if the record
     *         has no field at this ordinal
     */
    @Nonnull
    Term fieldType(@Nonnull final Term record, final int ordinal) {
        if (isDependent(record)) {
            return new Known(DEPENDENT);
        }
        final List<FieldTerm> fields = recordFields(record);
        Preconditions.checkArgument(ordinal >= 0 && ordinal < fields.size(), NO_SUCH_FIELD);
        return fields.get(ordinal).type();
    }

    /**
     * Returns the fields of the record that a term denotes, for a pack loop or a pack expansion in a record
     * constructor, which unroll over them. The record must be one that is not nullable, with a known record structure,
     * as for a field access.
     *
     * @param record the term of the record
     * @return the fields, in order, each with its name, its field number, and the term of its type
     * @throws IllegalArgumentException if the term does not denote a record that is not nullable, or if its record
     *         structure is not known
     */
    @Nonnull
    List<PackField> packFields(@Nonnull final Term record) {
        return recordFields(record)
                .stream()
                .map(field -> new PackField(field.name(), field.number(), field.type()))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns whether a term denotes a record whose fields are not known before a template instance: the dependent
     * type, or a record type with a field that stands for the fields of a pack, as a parameter
     * {@code a: record<repeat each F>} has in the body of a template, see {@link IGenericType}.
     *
     * @param term the term
     * @return whether the fields of the record are known only in a template instance
     */
    static boolean isPackRecord(@Nonnull final Term term) {
        final Term pruned = prune(term);
        if (isDependent(pruned)) {
            return true;
        }
        if (pruned instanceof Known known) {
            return known.type() instanceof IRecordType recordType && IGenericType.hasPack(recordType);
        }
        return pruned instanceof RecordTerm recordTerm && recordTerm.fields()
                .stream()
                .anyMatch(field -> prune(field.type()) instanceof Known known
                        && known.type() instanceof IGenericType genericType && genericType.isPack());
    }

    /**
     * Returns the term of the type of a nullable field access, {@code x?.f}: the type of the field at an ordinal of the
     * nullable record that a term denotes, made nullable, since the access gives null for a null record. A field
     * that is nullable already keeps its type.
     *
     * @param record the term of the record, which must denote a nullable record type
     * @param ordinal the position of the field in the record type, starting at 0
     * @return the term of the type of the field, made nullable
     * @throws IllegalArgumentException if the term does not denote a nullable record, if the record has no field at
     *         this ordinal, or if the type of the field cannot be nullable
     */
    @Nonnull
    Term nullableFieldType(@Nonnull final Term record, final int ordinal) {
        if (isDependent(record)) {
            return new Known(DEPENDENT);
        }
        final List<FieldTerm> fields = nullableRecordFields(record);
        Preconditions.checkArgument(ordinal >= 0 && ordinal < fields.size(), NO_SUCH_FIELD);
        return nullable(fields.get(ordinal).type());
    }

    /**
     * Returns the fields of the nullable record that a term denotes: a record term whose nullability is decided as
     * "nullable" at the access. A record whose nullability is still open is not enough: a record constructor makes its
     * record nullable only by its context, so without a nullable context, its record is never null, and
     * {@code (a: 1)?.a} fails. The record structure must be known at the access too, because many record types can
     * have a field with a given name.
     */
    @Nonnull
    private static List<FieldTerm> nullableRecordFields(@Nonnull final Term record) {
        final Term decomposed = decompose(prune(record));
        if (!(decomposed instanceof RecordTerm recordTerm) || !Nullabilities.isDecided(recordTerm.nullability())
                || !Nullabilities.isNullable(recordTerm.nullability())) {
            throw new IllegalArgumentException(NULLABLE_FIELD_ACCESS);
        }
        return recordTerm.fields();
    }

    /**
     * Returns the fields of the record that a term denotes. The term must denote a record structure: a known
     * record type, or a record term whose field types can still contain variables. A field access needs a record that
     * is not nullable, so it decides an open nullability of the record, as for a record constructor whose context left
     * its nullability open. An open variable is not enough, because many record types can have a field with a given
     * name. So the visitor requires the record structure to be known where a program accesses a field, as Swift does.
     */
    @Nonnull
    private List<FieldTerm> recordFields(@Nonnull final Term record) {
        final Term decomposed = decompose(prune(record));
        if (decomposed instanceof VariableTerm variableTerm && canBeRecord(variableTerm)) {
            throw new IllegalArgumentException("the type of a record must be known where a field of it is accessed");
        }
        if (!(decomposed instanceof RecordTerm recordTerm) || !nullabilities.require(recordTerm.nullability(), false)) {
            throw new IllegalArgumentException("a field access needs a record that is not nullable");
        }
        return recordTerm.fields();
    }

    /**
     * Returns whether an open variable can still get a record type that is not nullable. It cannot if it occurs as
     * {@code T?}, or if its constraint permits only primitive types or only nullable types. Examples: the literal
     * {@code 1} gets a variable whose constraint permits only numeric types, and {@code null} gets a variable whose
     * constraint permits only nullable types. So {@code 1.f} and {@code null.f} fail because the value is not a record
     * that is not nullable, not because its type is not known.
     */
    private static boolean canBeRecord(@Nonnull final VariableTerm variableTerm) {
        final Constraint constraint = variableTerm.variable().constraint;
        return !variableTerm.isNullable() && constraint.kinds() == null && !constraint.isNullable();
    }

    @Nonnull
    private Variable newVariable(@Nonnull final Constraint constraint) {
        final Variable variable = new Variable(constraint);
        variables.add(variable);
        return variable;
    }

    private boolean tryUnify(@Nonnull final Term first, @Nonnull final Term second) {
        final Term a = prune(first);
        final Term b = prune(second);
        // the dependent type absorbs the equation, see DEPENDENT
        if (isDependent(a) || isDependent(b)) {
            absorb(isDependent(a) ? b : a);
            return true;
        }
        if (a instanceof VariableTerm variableTerm) {
            return b instanceof VariableTerm other ? link(variableTerm, other) : bind(variableTerm, b);
        }
        if (b instanceof VariableTerm variableTerm) {
            return bind(variableTerm, a);
        }
        if (a instanceof Known knownA && b instanceof Known knownB) {
            return knownA.type().equals(knownB.type());
        }
        return unifyParts(decompose(a), decompose(b));
    }

    /**
     * Unifies two terms of the same structure part by part, with equal nullabilities.
     */
    private boolean unifyParts(@Nonnull final Term a, @Nonnull final Term b) {
        if (a instanceof LeafTerm leafA && b instanceof LeafTerm leafB) {
            return leafA.type().equals(leafB.type()) && nullabilities.equate(leafA.nullability(), leafB.nullability());
        }
        if (a instanceof ArrayTerm arrayA && b instanceof ArrayTerm arrayB) {
            return nullabilities.equate(arrayA.nullability(), arrayB.nullability())
                    && tryUnify(arrayA.elementType(), arrayB.elementType());
        }
        if (a instanceof RecordTerm recordA && b instanceof RecordTerm recordB) {
            if (recordA.fields().size() != recordB.fields().size()
                    || !nullabilities.equate(recordA.nullability(), recordB.nullability())) {
                return false;
            }
            for (int i = 0; i < recordA.fields().size(); i++) {
                final FieldTerm fieldA = recordA.fields().get(i);
                final FieldTerm fieldB = recordB.fields().get(i);
                if (!fieldA.name().equals(fieldB.name()) || !fieldA.number().equals(fieldB.number())
                        || !tryUnify(fieldA.type(), fieldB.type())) {
                    return false;
                }
            }
            return true;
        }
        if (a instanceof FunctionTerm functionA && b instanceof FunctionTerm functionB) {
            if (functionA.parameterTypes().size() != functionB.parameterTypes().size()
                    || !nullabilities.equate(functionA.nullability(), functionB.nullability())) {
                return false;
            }
            for (int i = 0; i < functionA.parameterTypes().size(); i++) {
                if (!tryUnify(functionA.parameterTypes().get(i), functionB.parameterTypes().get(i))) {
                    return false;
                }
            }
            return tryUnify(functionA.resultType(), functionB.resultType());
        }
        if (a instanceof StreamTerm streamA && b instanceof StreamTerm streamB) {
            return tryUnify(streamA.elementType(), streamB.elementType());
        }
        if (a instanceof MetaTerm metaA && b instanceof MetaTerm metaB) {
            return tryUnify(metaA.type(), metaB.type());
        }
        if (a instanceof TagTerm tagA && b instanceof TagTerm tagB) {
            return tagA.isTags() == tagB.isTags() && tryUnify(tagA.union(), tagB.union())
                    && tryUnify(tagA.member(), tagB.member());
        }
        return false;
    }

    /**
     * Requires the type of a value to be a subtype of an expected type, see {@link #requireSubtype}.
     *
     * @param message the message of the exception if the requirement is deferred and fails when it is checked
     */
    private boolean tryRequireSubtype(@Nonnull final Term value, @Nonnull final Term expected,
                                      @Nonnull final String message) {
        final Term source = prune(value);
        final Term target = prune(expected);
        // the dependent type absorbs the requirement, see DEPENDENT
        if (isDependent(source) || isDependent(target)) {
            absorb(isDependent(source) ? target : source);
            return true;
        }
        if (source instanceof VariableTerm sourceVariable && target instanceof VariableTerm targetVariable) {
            if (sourceVariable.variable() == targetVariable.variable()) {
                // T? is a subtype of T only if T is nullable itself; T is a subtype of T and of T?
                return !sourceVariable.isNullable() || targetVariable.isNullable()
                        || constrain(sourceVariable.variable(), Constraint.NULLABLE);
            }
            deferRequirement(new DeferredSubtypeRequirement(source, target, message));
            return true;
        }
        if (source instanceof VariableTerm sourceVariable) {
            return bindToShape(sourceVariable, target)
                    && requireSubtypeByParts(decompose(prune(source)), decompose(target), message);
        }
        if (target instanceof VariableTerm targetVariable) {
            return bindToShape(targetVariable, source)
                    && requireSubtypeByParts(decompose(source), decompose(prune(target)), message);
        }
        if (source instanceof Known knownSource && target instanceof Known knownTarget) {
            return knownSource.type().isSubtypeOf(knownTarget.type());
        }
        return requireSubtypeByParts(decompose(source), decompose(target), message);
    }

    /**
     * Adds the nullability constraints of a subtype requirement between two terms of the same structure, part by part.
     */
    private boolean requireSubtypeByParts(@Nonnull final Term a, @Nonnull final Term b, @Nonnull final String message) {
        if (a instanceof LeafTerm leafA && b instanceof LeafTerm leafB) {
            return leafA.type().equals(leafB.type())
                    && nullabilities.constrain(leafA.nullability(), leafB.nullability());
        }
        if (a instanceof ArrayTerm arrayA && b instanceof ArrayTerm arrayB) {
            return nullabilities.constrain(arrayA.nullability(), arrayB.nullability())
                    && tryRequireSubtype(arrayA.elementType(), arrayB.elementType(), message);
        }
        if (a instanceof RecordTerm recordA && b instanceof RecordTerm recordB) {
            if (recordA.fields().size() != recordB.fields().size()
                    || !nullabilities.constrain(recordA.nullability(), recordB.nullability())) {
                return false;
            }
            for (int i = 0; i < recordA.fields().size(); i++) {
                final FieldTerm fieldA = recordA.fields().get(i);
                final FieldTerm fieldB = recordB.fields().get(i);
                if (!fieldA.name().equals(fieldB.name()) || !fieldA.number().equals(fieldB.number())
                        || !tryRequireSubtype(fieldA.type(), fieldB.type(), message)) {
                    return false;
                }
            }
            return true;
        }
        if (a instanceof FunctionTerm functionA && b instanceof FunctionTerm functionB) {
            if (functionA.parameterTypes().size() != functionB.parameterTypes().size()
                    || !nullabilities.constrain(functionA.nullability(), functionB.nullability())) {
                return false;
            }
            for (int i = 0; i < functionA.parameterTypes().size(); i++) {
                // the order is reversed: the function must take each argument that the other function takes
                if (!tryRequireSubtype(functionB.parameterTypes().get(i), functionA.parameterTypes().get(i),
                        message)) {
                    return false;
                }
            }
            return tryRequireSubtype(functionA.resultType(), functionB.resultType(), message);
        }
        if (a instanceof StreamTerm streamA && b instanceof StreamTerm streamB) {
            return tryRequireSubtype(streamA.elementType(), streamB.elementType(), message);
        }
        if (a instanceof MetaTerm metaA && b instanceof MetaTerm metaB) {
            // a token names exactly one type, so a meta type has no subtypes
            return tryUnify(metaA.type(), metaB.type());
        }
        if (a instanceof TagTerm tagA && b instanceof TagTerm tagB) {
            // a token of a union has no subtypes either
            return tagA.isTags() == tagB.isTags() && tryUnify(tagA.union(), tagB.union())
                    && tryUnify(tagA.member(), tagB.member());
        }
        return false;
    }

    /**
     * Binds the variable of a variable term to the shape of another term, with new open nullabilities, so that a
     * subtype requirement can relate the nullabilities of the two. If the variable occurs as {@code T?}, the
     * nullability of {@code T} itself is new too, and the variable term is nullable at its top. So {@code T?} cannot
     * get the shape of a type that cannot be nullable.
     */
    private boolean bindToShape(@Nonnull final VariableTerm variableTerm, @Nonnull final Term other) {
        final Variable variable = variableTerm.variable();
        if (occurs(variable, other)) {
            return false;
        }
        final Term shape = copyShape(other);
        if ((variableTerm.isNullable() && !canBeNullable(shape)) || !allowsKinds(variable.constraint, shape)
                || (variable.constraint.isNullable() && !nullabilities.require(top(shape), true))) {
            return false;
        }
        setBinding(variable, shape);
        return true;
    }

    /**
     * Returns a term of the shape of a term that is not a variable term, with a new open nullability for each part.
     * An open variable in the term becomes a new open variable, which the subtype requirement of the parts relates to
     * it. A meta type has no subtypes, so its copy is the term itself.
     */
    @Nonnull
    private Term copyShape(@Nonnull final Term term) {
        final Term decomposed = decompose(term);
        if (decomposed instanceof LeafTerm leafTerm) {
            // void has no values, so it is never nullable
            return new LeafTerm(leafTerm.type(),
                    leafTerm.type().isVoid() ? Nullabilities.NOT_NULLABLE : nullabilities.newNullability());
        }
        if (decomposed instanceof ArrayTerm arrayTerm) {
            return new ArrayTerm(nullabilities.newNullability(), copyPart(arrayTerm.elementType()));
        }
        if (decomposed instanceof RecordTerm recordTerm) {
            return new RecordTerm(nullabilities.newNullability(), recordTerm.fields()
                    .stream()
                    .map(field -> new FieldTerm(copyPart(field.type()), field.name(), field.number()))
                    .collect(ImmutableList.toImmutableList()));
        }
        if (decomposed instanceof FunctionTerm functionTerm) {
            return new FunctionTerm(nullabilities.newNullability(), functionTerm.parameterTypes()
                    .stream()
                    .map(this::copyPart)
                    .collect(ImmutableList.toImmutableList()), copyPart(functionTerm.resultType()));
        }
        if (decomposed instanceof StreamTerm streamTerm) {
            return new StreamTerm(copyPart(streamTerm.elementType()));
        }
        return decomposed;
    }

    @Nonnull
    private Term copyPart(@Nonnull final Term part) {
        final Term pruned = prune(part);
        return pruned instanceof VariableTerm
                ? new VariableTerm(newVariable(Constraint.ANY), false)
                : copyShape(pruned);
    }

    /**
     * Binds the variable of a variable term so that the term denotes the target, if the constraint of the variable
     * allows that.
     */
    private boolean bind(@Nonnull final VariableTerm variableTerm, @Nonnull final Term target) {
        final Variable variable = variableTerm.variable();
        if (occurs(variable, target)) {
            return false;
        }
        final Term decomposed = decompose(target);
        final Term value;
        if (variableTerm.isNullable()) {
            // T? denotes the target, which must be nullable then; T has the parts of the target and a nullability
            // of its own, which is "nullable" only if T must be nullable
            if (!canBeNullable(decomposed) || !nullabilities.require(top(decomposed), true)) {
                return false;
            }
            final Nullability own =
                    variable.constraint.isNullable() ? Nullabilities.NULLABLE : nullabilities.newNullability();
            value = withTop(decomposed, own);
        } else {
            if (variable.constraint.isNullable() && !nullabilities.require(top(decomposed), true)) {
                return false;
            }
            value = target;
        }
        if (!allowsKinds(variable.constraint, value)) {
            return false;
        }
        setBinding(variable, value);
        return true;
    }

    /**
     * Unifies two variable terms: one variable becomes a term over the other one.
     */
    private boolean link(@Nonnull final VariableTerm first, @Nonnull final VariableTerm second) {
        if (first.variable() == second.variable()) {
            // T and T? are the same type only if T is nullable itself
            return first.isNullable() == second.isNullable() || constrain(first.variable(), Constraint.NULLABLE);
        }
        if (first.isNullable() && !second.isNullable()) {
            // T? = U: U is T made nullable
            return bindToVariable(second.variable(), new VariableTerm(first.variable(), true));
        }
        // T = U and T = U?, and T? = U?, which T = U solves
        return bindToVariable(first.variable(),
                new VariableTerm(second.variable(), second.isNullable() && !first.isNullable()));
    }

    /**
     * Binds a variable to a term over another variable. The constraint of the variable moves to the other variable,
     * without the requirement to be nullable if the term is the nullable version of the other variable, which satisfies
     * it.
     */
    private boolean bindToVariable(@Nonnull final Variable variable, @Nonnull final VariableTerm target) {
        final Constraint moved = target.isNullable() ? variable.constraint.withoutNullability() : variable.constraint;
        if (!constrain(target.variable(), moved)) {
            return false;
        }
        setBinding(variable, target);
        return true;
    }

    /**
     * Adds a constraint to a variable, if a type can satisfy both the new and the existing one.
     */
    private boolean constrain(@Nonnull final Variable variable, @Nonnull final Constraint constraint) {
        final Optional<Constraint> combined = variable.constraint.and(constraint);
        if (combined.isEmpty()) {
            return false;
        }
        final Constraint previous = variable.constraint;
        remember(() -> variable.constraint = previous);
        variable.constraint = combined.get();
        return true;
    }

    /**
     * Binds a variable, which a running trial unification undoes later.
     */
    private void setBinding(@Nonnull final Variable variable, @Nonnull final Term binding) {
        final Term previous = variable.binding;
        remember(() -> variable.binding = previous);
        variable.binding = binding;
    }

    /**
     * Records an action that undoes a change, if a trial unification is running, see {@link #wouldUnify}.
     */
    private void remember(@Nonnull final Runnable undo) {
        if (trail != null) {
            trail.add(undo);
        }
    }

    /**
     * Defers a subtype requirement between two open variables until one of the two variables is bound.
     */
    private void deferRequirement(@Nonnull final DeferredSubtypeRequirement requirement) {
        deferredRequirements.add(requirement);
    }

    /**
     * Checks each deferred subtype requirement of which one term is not an open variable now, see
     * {@link #requireSubtype}. A check can bind more variables, so the method repeats until each deferred requirement
     * is between two different open variables.
     *
     * @return the requirement that fails, or {@code null} if none does
     */
    @Nullable
    private DeferredSubtypeRequirement checkDeferredRequirements() {
        while (true) {
            final DeferredSubtypeRequirement failed = checkDeferredSubtypeRequirements();
            if (failed != null) {
                return failed;
            }
            // a concatenation can bind variables, which can make deferred subtype requirements checkable
            Optional<String> concatenated = checkDeferredConcatenations();
            if (concatenated == null) {
                // a token can bind its member type once its union is known
                concatenated = checkDeferredTags();
            }
            if (concatenated == null) {
                return null;
            }
            if (concatenated.isPresent()) {
                return new DeferredSubtypeRequirement(new Known(DEPENDENT), new Known(DEPENDENT), concatenated.get());
            }
        }
    }

    /**
     * Checks the deferred subtype requirements, see {@link #checkDeferredRequirements}.
     *
     * @return the requirement that fails, or {@code null} if none does
     */
    @Nullable
    private DeferredSubtypeRequirement checkDeferredSubtypeRequirements() {
        int index = 0;
        while (index < deferredRequirements.size()) {
            final DeferredSubtypeRequirement requirement = deferredRequirements.get(index);
            if (prune(requirement.value()) instanceof VariableTerm value
                    && prune(requirement.expected()) instanceof VariableTerm expected
                    && value.variable() != expected.variable()) {
                index++;
            } else {
                final int removedIndex = index;
                deferredRequirements.remove(removedIndex);
                if (!tryRequireSubtype(requirement.value(), requirement.expected(), requirement.message())) {
                    return requirement;
                }
                index = 0;
            }
        }
        return null;
    }

    private void checkDeferredRequirementsOrThrow() {
        final DeferredSubtypeRequirement failed = checkDeferredRequirements();
        if (failed != null) {
            throw new IllegalArgumentException(failed.message());
        }
    }

    /**
     * Returns whether a constraint allows a term that is not a variable term, as far as its kinds go: a constraint
     * with kinds allows only a primitive type of one of them, and a constraint of a record only a record type.
     */
    private static boolean allowsKinds(@Nonnull final Constraint constraint, @Nonnull final Term term) {
        if (constraint.isRecord() && !(decompose(term) instanceof RecordTerm)) {
            return false;
        }
        final ImmutableSet<IPrimitiveType.Kind> kinds = constraint.kinds();
        if (kinds == null) {
            return true;
        }
        return decompose(term) instanceof LeafTerm leafTerm && leafTerm.type() instanceof IPrimitiveType primitiveType
                && kinds.contains(primitiveType.kind());
    }

    /**
     * Returns whether the type of a term that is not a variable term and not a known term has a nullable version.
     * Void, a stream type, and a meta type have none, see {@link #nullable}.
     */
    private static boolean canBeNullable(@Nonnull final Term decomposed) {
        return !(decomposed instanceof StreamTerm || decomposed instanceof MetaTerm || decomposed instanceof TagTerm
                || (decomposed instanceof LeafTerm leafTerm && leafTerm.type().isVoid()));
    }

    /**
     * Returns the nullability of the top of a term that is not a variable term and not a known term.
     */
    @Nonnull
    private static Nullability top(@Nonnull final Term decomposed) {
        if (decomposed instanceof LeafTerm leafTerm) {
            return leafTerm.nullability();
        }
        if (decomposed instanceof ArrayTerm arrayTerm) {
            return arrayTerm.nullability();
        }
        if (decomposed instanceof RecordTerm recordTerm) {
            return recordTerm.nullability();
        }
        if (decomposed instanceof FunctionTerm functionTerm) {
            return functionTerm.nullability();
        }
        // a stream type or a meta type, which is never nullable
        return Nullabilities.NOT_NULLABLE;
    }

    /**
     * Returns a term that is not a variable term and not a known term with another nullability at its top. A stream
     * type and a meta type have no nullability, so they stay as they are.
     */
    @Nonnull
    private static Term withTop(@Nonnull final Term decomposed, @Nonnull final Nullability nullability) {
        if (decomposed instanceof LeafTerm leafTerm) {
            return new LeafTerm(leafTerm.type(), nullability);
        }
        if (decomposed instanceof ArrayTerm arrayTerm) {
            return new ArrayTerm(nullability, arrayTerm.elementType());
        }
        if (decomposed instanceof RecordTerm recordTerm) {
            return new RecordTerm(nullability, recordTerm.fields());
        }
        if (decomposed instanceof FunctionTerm functionTerm) {
            return new FunctionTerm(nullability, functionTerm.parameterTypes(), functionTerm.resultType());
        }
        return decomposed;
    }

    /**
     * Returns whether a variable occurs in a term. A variable must not be bound to a term it occurs in, as in
     * {@code T = [T]}: that would be an infinite type. A deferred subtype requirement between two open variables makes
     * their shapes equal. So the variable also occurs in the term if a variable that such requirements relate to it
     * occurs there. Example: in {@code pair(a: x, b: (a: x))} with {@code pair<T>(a: T, b: T)}, where the type of
     * {@code x} is open, the type of {@code x} must be a subtype of {@code T} and of the type of the field of the
     * record. So {@code T} cannot be that record.
     */
    private boolean occurs(@Nonnull final Variable variable, @Nonnull final Term term) {
        final Set<Variable> connected = new LinkedHashSet<>();
        connected.add(variable);
        boolean changed = true;
        while (changed) {
            changed = false;
            for (final DeferredSubtypeRequirement requirement : deferredRequirements) {
                if (prune(requirement.value()) instanceof VariableTerm value
                        && prune(requirement.expected()) instanceof VariableTerm expected
                        && connected.contains(value.variable()) != connected.contains(expected.variable())) {
                    connected.add(value.variable());
                    connected.add(expected.variable());
                    changed = true;
                }
            }
        }
        return occursAny(connected, term);
    }

    private static boolean occursAny(@Nonnull final Set<Variable> variables, @Nonnull final Term term) {
        final Term pruned = prune(term);
        if (pruned instanceof VariableTerm variableTerm) {
            return variables.contains(variableTerm.variable());
        }
        if (pruned instanceof ArrayTerm arrayTerm) {
            return occursAny(variables, arrayTerm.elementType());
        }
        if (pruned instanceof RecordTerm recordTerm) {
            return recordTerm.fields().stream().anyMatch(field -> occursAny(variables, field.type()));
        }
        if (pruned instanceof FunctionTerm functionTerm) {
            return functionTerm.parameterTypes()
                    .stream()
                    .anyMatch(parameterType -> occursAny(variables, parameterType))
                    || occursAny(variables, functionTerm.resultType());
        }
        if (pruned instanceof StreamTerm streamTerm) {
            return occursAny(variables, streamTerm.elementType());
        }
        if (pruned instanceof MetaTerm metaTerm) {
            return occursAny(variables, metaTerm.type());
        }
        if (pruned instanceof TagTerm tagTerm) {
            return occursAny(variables, tagTerm.union()) || occursAny(variables, tagTerm.member());
        }
        return false;
    }

    /**
     * Returns the term that a term denotes at its top level. The method follows the bindings of variables until it
     * gets a term that is not a bound variable. It does not go into the parts of a compound term, and it changes
     * nothing. For a variable that occurs as {@code T?}, it makes the result nullable. Example: if
     * {@code vX := vP2} and {@code vP2 := [vT]}, the term {@code vX} prunes to {@code [vT]}, also if {@code vT} is
     * open.
     */
    @Nonnull
    private static Term prune(@Nonnull final Term term) {
        if (term instanceof VariableTerm variableTerm) {
            final Term binding = variableTerm.variable().binding;
            if (binding != null) {
                return variableTerm.isNullable() ? nullable(prune(binding)) : prune(binding);
            }
        }
        return term;
    }

    /**
     * Returns a term for the type of a term made nullable. For a variable term, that is the variable as {@code T?}, so
     * the result denotes the type of the variable made nullable once the variable is bound. The visitor uses it for
     * {@code #nullable(x)}, whose type is the type of {@code x} made nullable, and for the value of an {@code if let},
     * which must be nullable.
     *
     * @param term the term, which must not denote a stream type, a meta type, or {@code void}
     * @return the term of the nullable version of the type
     * @throws IllegalArgumentException if the term denotes a stream type, a meta type, or {@code void}
     */
    @Nonnull
    static Term nullable(@Nonnull final Term term) {
        if (term instanceof Known known) {
            return new Known(known.type().withNullability(true));
        }
        if (term instanceof VariableTerm variableTerm) {
            return new VariableTerm(variableTerm.variable(), true);
        }
        if (term instanceof LeafTerm leafTerm) {
            Preconditions.checkArgument(!leafTerm.type().isVoid(), "void cannot be nullable");
            return new LeafTerm(leafTerm.type(), Nullabilities.NULLABLE);
        }
        if (term instanceof ArrayTerm arrayTerm) {
            return new ArrayTerm(Nullabilities.NULLABLE, arrayTerm.elementType());
        }
        if (term instanceof RecordTerm recordTerm) {
            return new RecordTerm(Nullabilities.NULLABLE, recordTerm.fields());
        }
        if (term instanceof FunctionTerm functionTerm) {
            return new FunctionTerm(Nullabilities.NULLABLE, functionTerm.parameterTypes(), functionTerm.resultType());
        }
        throw new IllegalArgumentException("a stream type or a meta type cannot be nullable");
    }

    /**
     * Returns a term of the structure of a known type, whose parts are terms of their own and whose nullabilities are
     * the constants of the known type, so that it can be unified part by part with a term that contains variables. A
     * known type without parts becomes a {@code LeafTerm}. Other terms are returned as they are.
     */
    @Nonnull
    private static Term decompose(@Nonnull final Term term) {
        if (!(term instanceof Known known)) {
            return term;
        }
        final IType type = known.type();
        final Nullability nullability = Nullabilities.of(type.isNullable());
        if (type instanceof IArrayType arrayType) {
            return new ArrayTerm(nullability, new Known(arrayType.elementType()));
        }
        if (type instanceof IRecordType recordType) {
            return new RecordTerm(nullability, recordType.fields()
                    .stream()
                    .map(field -> new FieldTerm(new Known(field.type()), field.name(), field.number()))
                    .collect(ImmutableList.toImmutableList()));
        }
        if (type instanceof IFunctionType functionType) {
            return new FunctionTerm(nullability, functionType.parameterTypes()
                    .stream()
                    .<Term>map(Known::new)
                    .collect(ImmutableList.toImmutableList()), new Known(functionType.resultType()));
        }
        if (type instanceof IStreamType streamType) {
            return new StreamTerm(new Known(streamType.elementType()));
        }
        if (type instanceof IMetaType metaType) {
            return new MetaTerm(new Known(metaType.type()));
        }
        if (type instanceof ITagType || type instanceof ITagsType) {
            final List<IType> parts = IGenericType.parts(type);
            return new TagTerm(type instanceof ITagsType, new Known(parts.get(0)), new Known(parts.get(1)));
        }
        return new LeafTerm(type.withNullability(false), nullability);
    }

    /**
     * Returns the term for a type in which the type parameters of the substitution are inference variables.
     *
     * <p>The variable of a parameter pack stands for the record of the fields of the pack, see {@link IGenericType}.
     * So a record whose only field is the expansion of a pack, {@code record<repeat each F>}, is the variable of
     * {@code F}, made nullable for {@code record<repeat each F>?}. A call binds it to the record of its argument. Each
     * other record that expands a pack of the substitution, such as {@code record<repeat each A, repeat each B>}, is a
     * new variable, which a deferred concatenation binds once the variables of its packs have record structures, see
     * {@link #checkDeferredConcatenations}.</p>
     */
    @Nonnull
    private Term toTerm(@Nonnull final IType type, @Nonnull final Map<String, Variable> substitution) {
        if (substitution.isEmpty()) {
            return new Known(type);
        }
        if (type instanceof IGenericType genericType) {
            final Variable variable = substitution.get(genericType.name());
            return variable == null ? new Known(type) : new VariableTerm(variable, genericType.isNullable());
        }
        final Nullability nullability = Nullabilities.of(type.isNullable());
        if (type instanceof IArrayType arrayType) {
            return new ArrayTerm(nullability, toTerm(arrayType.elementType(), substitution));
        }
        if (type instanceof IRecordType recordType) {
            final Optional<String> pack = IGenericType.packOf(recordType);
            if (pack.isPresent() && substitution.containsKey(pack.get())) {
                return new VariableTerm(substitution.get(pack.get()), recordType.isNullable());
            }
            if (IGenericType.hasPack(recordType) && recordType.fields().stream().anyMatch(field ->
                    field.type() instanceof IGenericType genericType && substitution.containsKey(genericType.name()))) {
                return concatenation(recordType, nullability, substitution);
            }
            return new RecordTerm(nullability, recordType.fields()
                    .stream()
                    .map(field -> new FieldTerm(toTerm(field.type(), substitution), field.name(), field.number()))
                    .collect(ImmutableList.toImmutableList()));
        }
        if (type instanceof IFunctionType functionType) {
            return new FunctionTerm(nullability, functionType.parameterTypes()
                    .stream()
                    .map(parameterType -> toTerm(parameterType, substitution))
                    .collect(ImmutableList.toImmutableList()), toTerm(functionType.resultType(), substitution));
        }
        if (type instanceof IStreamType streamType) {
            return new StreamTerm(toTerm(streamType.elementType(), substitution));
        }
        if (type instanceof IMetaType metaType) {
            return new MetaTerm(toTerm(metaType.type(), substitution));
        }
        if (type instanceof ITagType || type instanceof ITagsType) {
            final List<IType> parts = IGenericType.parts(type);
            return new TagTerm(type instanceof ITagsType, toTerm(parts.get(0), substitution),
                    toTerm(parts.get(1), substitution));
        }
        return new Known(type);
    }

    /**
     * Returns a new variable for a record that expands packs of a substitution together with other fields or other
     * packs, and defers its binding until the variables of the packs have record structures, see
     * {@link #checkDeferredConcatenations}.
     *
     * <p>Example: for {@code record<id: int, repeat each F>} and {@code vF}, the method returns {@code vR}. Once
     * {@code vF} is {@code record<a: vA>}, the concatenation binds {@code vR := record<id: int, a: vA>}.</p>
     */
    @Nonnull
    private Term concatenation(@Nonnull final IRecordType recordType, @Nonnull final Nullability nullability,
                               @Nonnull final Map<String, Variable> substitution) {
        final ImmutableList.Builder<ConcatenationPart> parts = ImmutableList.builder();
        for (final IRecordType.Field field : recordType.fields()) {
            if (field.type() instanceof IGenericType genericType && genericType.isPack()
                    && substitution.containsKey(genericType.name())) {
                parts.add(new ConcatenationPart(null, new VariableTerm(substitution.get(genericType.name()), false)));
            } else {
                parts.add(new ConcatenationPart(
                        new FieldTerm(toTerm(field.type(), substitution), field.name(), field.number()), null));
            }
        }
        final Variable result = newVariable(Constraint.ANY);
        deferredConcatenations.add(new DeferredConcatenation(result, nullability, parts.build()));
        return new VariableTerm(result, false);
    }

    /**
     * Binds the variable of the first deferred concatenation whose packs have record structures now, see
     * {@link #concatenation}: the record of its fields, in which the fields of each pack are the fields of the record
     * of the pack.
     *
     * @return {@code null} if no concatenation is ready, the empty optional if one was bound, or the message of the
     *         failure if the fields have names or field numbers that are not distinct, or if the binding fails
     */
    @Nullable
    @SuppressWarnings("PMD.AvoidReturningNull")
    private Optional<String> checkDeferredConcatenations() {
        for (int index = 0; index < deferredConcatenations.size(); index++) {
            final DeferredConcatenation concatenation = deferredConcatenations.get(index);
            final List<FieldTerm> fields = concatenatedFields(concatenation);
            if (fields != null) {
                final int removedIndex = index;
                deferredConcatenations.remove(removedIndex);
                if (!hasDistinctNamesAndNumbers(fields)) {
                    return Optional.of(CONCATENATION_FIELDS);
                }
                return tryUnify(new VariableTerm(concatenation.result(), false),
                        new RecordTerm(concatenation.nullability(), ImmutableList.copyOf(fields)))
                        ? Optional.empty()
                        : Optional.of(CONCATENATION_MISMATCH);
            }
        }
        return null;
    }

    /**
     * Returns the fields of a deferred concatenation, or {@code null} if a pack of it has no record structure yet.
     */
    @Nullable
    private static List<FieldTerm> concatenatedFields(@Nonnull final DeferredConcatenation concatenation) {
        final List<FieldTerm> fields = new ArrayList<>();
        for (final ConcatenationPart part : concatenation.parts()) {
            if (part.field() != null) {
                fields.add(part.field());
            } else {
                final Term pack = decompose(prune(Objects.requireNonNull(part.pack())));
                if (!(pack instanceof RecordTerm recordTerm)) {
                    return null;
                }
                fields.addAll(recordTerm.fields());
            }
        }
        return fields;
    }

    /**
     * Binds the member type of the first token of tags whose union is known now, see {@link #contextTag}: the member
     * type of the tag, or the sub-union of the tags.
     *
     * @return {@code null} if no token is ready, the empty optional if one was bound, or the message of the failure
     */
    @Nullable
    @SuppressWarnings("PMD.AvoidReturningNull")
    private Optional<String> checkDeferredTags() {
        for (int index = 0; index < deferredTags.size(); index++) {
            final DeferredTag tag = deferredTags.get(index);
            final Optional<IUnionType> union = knownUnion(tag.union());
            if (union.isPresent()) {
                final int removedIndex = index;
                deferredTags.remove(removedIndex);
                final Optional<IType> member = tagMember(union.get(), tag.tagNames(), tag.isTags());
                if (member.isEmpty()) {
                    return Optional.of(TAG_OF_UNION);
                }
                return tryUnify(tag.member(), new Known(member.get())) ? Optional.empty() : Optional.of(TAG_MISMATCH);
            }
        }
        return null;
    }

    /**
     * Returns the member type of a tag of a tagged union, or the sub-union of several tags of it.
     *
     * @param union the union
     * @param tagNames the names of the tags, which are distinct
     * @param isTags whether the result is the sub-union of the tags, and not the member type of one tag
     * @return the member type or the sub-union, or empty if the union is not tagged, or if a name is not one of its
     *         tags
     */
    @Nonnull
    static Optional<IType> tagMember(@Nonnull final IUnionType union, @Nonnull final List<String> tagNames,
                                     final boolean isTags) {
        final Optional<IEnumType> discriminator = union.discriminator();
        if (discriminator.isEmpty() || (!isTags && tagNames.size() != 1)) {
            return Optional.empty();
        }
        final ImmutableList.Builder<IUnionType.Member> members = ImmutableList.builder();
        for (final String name : tagNames) {
            final Optional<IEnumType.Value> tag = discriminator.get().values()
                    .stream()
                    .filter(value -> value.name().equals(name))
                    .findFirst();
            final Optional<IType> member = tag.flatMap(union::memberType);
            if (member.isEmpty()) {
                return Optional.empty();
            }
            if (!isTags) {
                return member;
            }
            members.add(new IUnionType.Member(tag.get(), member.get()));
        }
        return Optional.of(IUnionType.tagged(false, discriminator.get(), members.build()));
    }

    private static boolean hasDistinctNamesAndNumbers(@Nonnull final List<FieldTerm> fields) {
        final List<String> names = fields.stream().map(FieldTerm::name).flatMap(Optional::stream)
                .collect(ImmutableList.toImmutableList());
        final List<Integer> numbers = fields.stream().map(FieldTerm::number).flatMap(Optional::stream)
                .collect(ImmutableList.toImmutableList());
        return names.stream().distinct().count() == names.size()
                && numbers.stream().distinct().count() == numbers.size();
    }

    /**
     * The kinds of literals, with the types that each can denote, as in Swift: an integer literal can be of any numeric
     * type, and {@code null} of any nullable type. Every literal can also be of the nullable version of such a type.
     */
    enum LiteralKind {
        INTEGER(ImmutableSet.of(IPrimitiveType.Kind.INT, IPrimitiveType.Kind.BIGINT, IPrimitiveType.Kind.HALF,
                IPrimitiveType.Kind.FLOAT, IPrimitiveType.Kind.DOUBLE), false),
        FLOATING(ImmutableSet.of(IPrimitiveType.Kind.HALF, IPrimitiveType.Kind.FLOAT, IPrimitiveType.Kind.DOUBLE), false),
        STRING(ImmutableSet.of(IPrimitiveType.Kind.STRING), false),
        BOOLEAN(ImmutableSet.of(IPrimitiveType.Kind.BOOLEAN), false),
        NULL(null, true);

        @Nonnull
        private final Constraint constraint;

        LiteralKind(@Nullable final ImmutableSet<IPrimitiveType.Kind> kinds, final boolean isNullable) {
            this.constraint = new Constraint(kinds, isNullable);
        }
    }

    /**
     * A type that can contain inference variables and open nullabilities. An {@link IType} cannot contain them, so the
     * fragments contain no terms. The visitor gets terms from {@link TypeInference#known},
     * {@link TypeInference#unknown}, {@link TypeInference#literal}, {@link TypeInference#recordConstructor},
     * {@link TypeInference#arrayConstructor}, {@link TypeInference#closure}, {@link TypeInference#enumValue},
     * {@link TypeInference#function}, {@link TypeInference#array}, {@link TypeInference#stream},
     * {@link TypeInference#meta}, and {@link TypeInference#instantiate}. It gives the terms back to
     * {@link TypeInference}, and it does not read their parts. Only {@link TypeInference} does that.
     *
     * <p>A {@code Known} term contains a type without variables, whose nullabilities are fixed. A {@code VariableTerm}
     * refers to a variable. A {@code LeafTerm} contains a type without parts and its nullability, which can be open.
     * Each type that contains other types has a compound term kind, with a term for each part: {@code ArrayTerm},
     * {@code RecordTerm}, {@code FunctionTerm}, {@code StreamTerm}, {@code MetaTerm}, and {@code TagTerm} for the token
     * types of unions; the first three also have a nullability. A union type is a leaf: unions with type parameters are
     * not supported yet. Each part of a term can be a {@code VariableTerm}. So a term can describe a type with unknown
     * parts, for example {@code [vT]}, an array of an unknown element type. The interface is sealed, and these nine
     * records in this file are its only implementations.</p>
     *
     * <p>All terms are immutable records. But a {@code VariableTerm} refers to a {@link Variable}, and a term refers to
     * {@link Nullability} objects, which are mutable. So the type that a term denotes changes when the inference
     * binds a variable in it or decides one of its nullabilities. Example: after {@code vT := int}, the term
     * {@code [vT]} denotes an array of ints, and the term itself is unchanged.</p>
     */
    sealed interface Term {
    }

    /**
     * The type of a reference to a function, with an inference variable for each type parameter of the function, see
     * {@link TypeInference#instantiate}.
     *
     * @param type the type of the reference
     * @param typeArguments the variables for the type parameters of the function, in order
     */
    record Instantiation(@Nonnull Term type, @Nonnull ImmutableList<Term> typeArguments) {
    }

    /**
     * The choice of the variant of an overloaded function for one call or reference, see {@link TypeInference#choose}.
     * The inference makes the choice, and the builder of the reference reads it once the inference is solved.
     */
    static final class Choice {
        @Nonnull
        private final ImmutableList<Term> typeArguments;
        @Nonnull
        private final Term resultType;
        @Nonnull
        private final ImmutableList<IFunctionFragment> variants;
        /**
         * The variants that fitted the choice at its last test, see {@link TypeInference#fittingVariants}, and at first
         * all variants. More requirements can only remove variants from those that fit, so the next test needs to test
         * only these. The dependent type is the one exception, because it absorbs each requirement, see
         * {@link TypeInference#absorb}. The trail records each change, so a trial that ends without its changes also
         * restores the list.
         */
        @Nonnull
        private ImmutableList<IFunctionFragment> fitting;
        /**
         * The terms of each variant with a pattern key, see {@link TypeInference#patternInstance}.
         */
        @Nonnull
        private final ImmutableMap<IFunctionFragment, PatternInstance> patterns;
        @Nullable
        private IFunctionFragment chosen;
        /**
         * Whether the type arguments of the choice depend on a type parameter, so that the choice has no variant until
         * a template instance of the generic function around it, see {@link TypeInference#DEPENDENT}.
         */
        private boolean isDependent;

        private Choice(@Nonnull final ImmutableList<Term> typeArguments, @Nonnull final Term resultType,
                       @Nonnull final ImmutableList<IFunctionFragment> variants,
                       @Nonnull final ImmutableMap<IFunctionFragment, PatternInstance> patterns) {
            this.typeArguments = typeArguments;
            this.resultType = resultType;
            this.variants = variants;
            this.fitting = variants;
            this.patterns = patterns;
        }

        /**
         * Returns the terms of the types that the type parameters of the chosen variant stand for: the variables that
         * the choice bound, see {@link TypeInference#patternInstance}. The reference to a variant with a pattern key
         * has these types as its type arguments.
         *
         * @return one term for each type parameter of the chosen variant, in order, and none for a concrete key
         * @throws IllegalStateException if the variant is not chosen yet, see {@link #chosen()}
         */
        @Nonnull
        List<Term> patternArguments() {
            final PatternInstance pattern = patterns.get(chosen());
            return pattern == null ? ImmutableList.of() : pattern.typeArguments();
        }

        /**
         * Returns the chosen variant.
         *
         * @return the variant that the call or the reference calls
         * @throws IllegalStateException if the variant is not chosen yet, which is the case before
         *         {@link TypeInference#solve()}
         */
        @Nonnull
        IFunctionFragment chosen() {
            Preconditions.checkState(!isDependent, "a dependent call has a variant only in a template instance of its "
                    + "generic function");
            if (chosen == null) {
                throw new IllegalStateException("the variant of an overloaded function is chosen when its inference "
                        + "is solved");
            }
            return chosen;
        }

        /**
         * Returns whether the choice still needs a variant: it has none, and it is not dependent.
         */
        private boolean isOpen() {
            return chosen == null && !isDependent;
        }

        /**
         * Returns the terms that a variant must fit: the type arguments of the reference, followed by its result type.
         */
        @Nonnull
        private List<Term> terms() {
            return ImmutableList.<Term>builder().addAll(typeArguments).add(resultType).build();
        }
    }

    /**
     * A subtype requirement between two open variables, which the inference defers until one of the two variables is
     * bound, see {@link TypeInference#requireSubtype}.
     *
     * @param value the term of the type of the value
     * @param expected the term of the expected type
     * @param message the message of the exception if the requirement fails when the inference checks it
     */
    private record DeferredSubtypeRequirement(@Nonnull Term value, @Nonnull Term expected, @Nonnull String message) {
    }

    /**
     * The cheapest combinations of variants that a search found so far, see {@link TypeInference#search}. The cost of a
     * combination is first the number of literals whose kind is not their default kind, then the cost of the
     * nullabilities, see {@link SolutionCost} and {@link TypeInference#tryChooseByCost()}.
     */
    private static final class CheapestSolutions {
        /**
         * The cost of the cheapest combination so far, or {@code null} before the first.
         */
        @Nullable
        private SolutionCost cost;
        /**
         * The combinations of that cost, each with one variant for each searched choice, in order.
         */
        @Nonnull
        private final List<Solution> solutions = new ArrayList<>();

        /**
         * Compares a cost with the cost of the cheapest combination so far, see {@link SolutionCost}.
         *
         * @return a negative number if the cost is lower, zero if it is the same, and a positive number if it is higher
         */
        private int compare(@Nonnull final SolutionCost otherCost) {
            return cost == null ? -1 : otherCost.compareTo(cost);
        }
    }

    /**
     * The cost of a solution of the statement or of a component, see {@link TypeInference#tryChooseByCost()}. A cost is
     * lower than another cost if it has fewer literals of another kind, or as many literals of another kind and a
     * lower cost of the nullabilities, see {@link Nullabilities.Cost}.
     *
     * @param literals the number of literals whose kind is not their default kind
     * @param nullabilities the cost of the nullabilities: the nullable literals and the nullability differences
     */
    private record SolutionCost(int literals, @Nonnull Nullabilities.Cost nullabilities)
            implements Comparable<SolutionCost> {
        @Override
        public int compareTo(@Nonnull final SolutionCost other) {
            return literals == other.literals
                    ? nullabilities.compareTo(other.nullabilities)
                    : Integer.compare(literals, other.literals);
        }

        /**
         * Returns this cost less another cost, part by part.
         */
        @Nonnull
        private SolutionCost minus(@Nonnull final SolutionCost other) {
            return new SolutionCost(literals - other.literals, new Nullabilities.Cost(
                    nullabilities.nullableLiterals() - other.nullabilities.nullableLiterals(),
                    nullabilities.differences() - other.nullabilities.differences()));
        }
    }

    /**
     * A complete combination of variants of the search, see {@link TypeInference#search}.
     *
     * @param variants one variant for each searched choice, in order
     * @param types the types of the key and of the result type of each searched choice, in the same order, see
     *        {@link TypeInference#trySolutionTypes}; an element is {@code null} if the types do not resolve
     */
    private record Solution(@Nonnull List<IFunctionFragment> variants, @Nonnull List<List<IType>> types) {
    }

    /**
     * A literal of the statement, see {@link TypeInference#literal}.
     *
     * @param variable the variable of the type of the literal, which equations can make the variable of other terms
     *        too
     * @param defaultKind the kind that the literal has if no requirement determines it: the default kind of the
     *        constraint of its literal kind, see {@link TypeInference#defaultKind}
     */
    private record InferredLiteral(@Nonnull Variable variable, @Nonnull IPrimitiveType.Kind defaultKind) {
    }

    /**
     * A field of a record that a pack loop or a pack expansion unrolls over, see {@link TypeInference#packFields}.
     *
     * @param name the name of the field, if it has one
     * @param number the field number, if the field states one
     * @param type the term of the type of the field
     */
    record PackField(@Nonnull Optional<String> name, @Nonnull Optional<Integer> number, @Nonnull Term type) {
    }

    /**
     * A record that expands packs together with other fields, whose variable a concatenation binds once its packs have
     * record structures, see {@link TypeInference#concatenation}.
     *
     * @param result the variable of the record
     * @param nullability the nullability of the record
     * @param parts the fields and the packs of the record, in order
     */
    private record DeferredConcatenation(@Nonnull Variable result, @Nonnull Nullability nullability,
                                         @Nonnull ImmutableList<ConcatenationPart> parts) {
    }

    /**
     * A token of tags whose union comes from its context, see {@link TypeInference#contextTag}.
     *
     * @param union the term of the union
     * @param tagNames the names of the tags
     * @param member the term of the member type of the tag, or of the sub-union of the tags
     * @param isTags whether the token is for several members
     */
    private record DeferredTag(@Nonnull Term union, @Nonnull ImmutableList<String> tagNames, @Nonnull Term member,
                               boolean isTags) {
    }

    /**
     * A part of a deferred concatenation: a field, or the term of a pack, which stands for the record of its fields.
     *
     * @param field the field, or {@code null} for a pack
     * @param pack the term of the pack, or {@code null} for a field
     */
    private record ConcatenationPart(@Nullable FieldTerm field, @Nullable Term pack) {
    }

    /**
     * The terms of a variant with a pattern key for one choice, see {@link TypeInference#patternInstance}.
     *
     * @param terms the terms of the key and of the result type, in the order of {@link Choice#terms()}
     * @param typeArguments the variables of the type parameters of the variant, in order, which become the type
     *        arguments of the reference once the choice takes the variant
     * @param concatenations the deferred concatenations that the terms made, which a choice that does not take the
     *        variant removes, see {@link TypeInference#dropConcatenationsOfOtherVariants}
     */
    private record PatternInstance(@Nonnull ImmutableList<Term> terms, @Nonnull ImmutableList<Term> typeArguments,
                                   @Nonnull ImmutableList<DeferredConcatenation> concatenations) {
    }

    /**
     * A type without inference variables, whose nullabilities are fixed. No inference can change it.
     */
    private record Known(@Nonnull IType type) implements Term {
    }

    /**
     * A type without parts and with a nullability that can be open: a primitive type, a vector type, an enum type, an
     * extern type, or a type parameter of a function, which a statement in the body of the function uses as a type.
     *
     * @param type the type, not nullable
     * @param nullability the nullability of the type
     */
    private record LeafTerm(@Nonnull IType type, @Nonnull Nullability nullability) implements Term {
    }

    /**
     * A reference to an inference variable. It denotes the type of the variable, made nullable if
     * {@code isNullable}, as {@code T?} does. Several terms can refer to one variable, so one binding changes all of
     * them.
     */
    private record VariableTerm(@Nonnull Variable variable, boolean isNullable) implements Term {
    }

    private record ArrayTerm(@Nonnull Nullability nullability, @Nonnull Term elementType) implements Term {
    }

    private record RecordTerm(@Nonnull Nullability nullability, @Nonnull ImmutableList<FieldTerm> fields)
            implements Term {
    }

    private record FieldTerm(@Nonnull Term type, @Nonnull Optional<String> name, @Nonnull Optional<Integer> number) {
    }

    private record FunctionTerm(@Nonnull Nullability nullability, @Nonnull ImmutableList<Term> parameterTypes,
                                @Nonnull Term resultType) implements Term {
    }

    private record StreamTerm(@Nonnull Term elementType) implements Term {
    }

    private record MetaTerm(@Nonnull Term type) implements Term {
    }

    /**
     * The term of a token type of a union: {@code tag<U, T>}, or {@code tags<U, S>} if {@code isTags}. The token type has
     * no nullability of its own, as a meta type.
     *
     * @param isTags whether the term is of a token for several members
     * @param union the term of the union
     * @param member the term of the member type, or of the sub-union for several members
     */
    private record TagTerm(boolean isTags, @Nonnull Term union, @Nonnull Term member) implements Term {
    }

    /**
     * An inference variable: a type that the inference does not know yet. It and the nullabilities are the only mutable
     * objects of an inference, and only {@link TypeInference} changes them.
     * <ul>
     *     <li>{@code binding} is null while the variable is open. The inference sets it one time, to a term of any
     *     kind: a {@code Known} term, a {@code VariableTerm} that links the variable to another open variable, or a
     *     term that can contain other variables. {@link TypeInference#solve()} can set it to a default type.</li>
     *     <li>{@code constraint} limits the terms that the variable can get. While the variable is open, the inference
     *     can narrow it. When the inference links two open variables, the constraint of the first variable moves to
     *     the second.</li>
     * </ul>
     * Example: the literal {@code 42} gets a variable whose constraint permits only numeric types. So {@code bigint} is
     * a permitted binding, and {@code string} is not.
     */
    private static final class Variable {
        @Nullable
        private Term binding;
        @Nonnull
        private Constraint constraint;

        private Variable(@Nonnull final Constraint constraint) {
            this.constraint = constraint;
        }
    }

    /**
     * What an inference variable requires of its type: a primitive type of one of the given kinds, or any type if there
     * are no kinds; a nullable type if {@code isNullable}; and a record type if {@code isRecord}, as for the variable
     * of a parameter pack, which stands for the record of the fields of the pack, see {@link #toTerm}.
     *
     * @param kinds the kinds of primitive types allowed, or {@code null} for any type
     * @param isNullable whether the type must be nullable
     * @param isRecord whether the type must be a record type
     */
    private record Constraint(@Nullable ImmutableSet<IPrimitiveType.Kind> kinds, boolean isNullable,
                              boolean isRecord) {
        @Nonnull
        private static final Constraint ANY = new Constraint(null, false);
        @Nonnull
        private static final Constraint NULLABLE = new Constraint(null, true);
        @Nonnull
        private static final Constraint RECORD = new Constraint(null, false, true);

        private Constraint(@Nullable final ImmutableSet<IPrimitiveType.Kind> kinds, final boolean isNullable) {
            this(kinds, isNullable, false);
        }

        /**
         * Returns the constraint of a type that satisfies both this constraint and the other one, or empty if no type
         * does.
         */
        @Nonnull
        private Optional<Constraint> and(@Nonnull final Constraint other) {
            final ImmutableSet<IPrimitiveType.Kind> commonKinds;
            if (kinds == null) {
                commonKinds = other.kinds;
            } else if (other.kinds == null) {
                commonKinds = kinds;
            } else {
                commonKinds = Sets.intersection(kinds, other.kinds).immutableCopy();
            }
            final boolean commonIsRecord = isRecord || other.isRecord;
            if (commonKinds != null && (commonKinds.isEmpty() || commonIsRecord)) {
                // no primitive type is a record type
                return Optional.empty();
            }
            return Optional.of(new Constraint(commonKinds, isNullable || other.isNullable, commonIsRecord));
        }

        @Nonnull
        private Constraint withoutNullability() {
            return new Constraint(kinds, false, isRecord);
        }

        /**
         * Returns the type of a literal that no requirement determines: the default kind of this constraint, see
         * {@link TypeInference#defaultKind}, nullable only if this constraint requires it.
         */
        @Nonnull
        private Optional<Term> defaultType() {
            return defaultKind(this).map(kind -> new Known(new IPrimitiveType(kind, isNullable)));
        }
    }
}
