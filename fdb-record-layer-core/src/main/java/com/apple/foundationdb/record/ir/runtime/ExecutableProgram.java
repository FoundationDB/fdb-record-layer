/*
 * ExecutableProgram.java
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursor;
import com.apple.foundationdb.record.cursors.LazyCursor;
import com.apple.foundationdb.record.ir.JavaCoordinates;
import com.apple.foundationdb.record.ir.cascades.CascadesTypeConverter;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.fragments.ITagType;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedVarFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaType;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IResolvedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.resolution.FragmentRewriter;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * A program that can run: the output of linking, the last phase of compilation. It holds the resolved program, the
 * call site of every specialization of an extern function that the program uses, and the type repository of the
 * program. Linking needs no record store, so one executable program can run many times.
 *
 * <p>Linking binds the program to the Java runtime, before any run starts:</p>
 * <ul>
 *     <li>It finds the call-site initializer of each extern function that the code uses, through the {@code @java}
 *     annotations, see {@link JavaCoordinates} and {@link CallSite}. It runs the initializer once for each
 *     specialization, that is, for each distinct {@link IFunctionReferenceFragment}: two references are the same
 *     specialization if they have the same function, the same type arguments, and the same type.</li>
 *     <li>It registers every record type and every enum type of the program in the type repository, so that the run
 *     can build messages and enum values.</li>
 * </ul>
 * Linking rejects a program that it cannot run: a reference to a function that FRL-IR defines, which lowering must
 * replace first; an extern function without an initializer; and a type without a representation at run time, such as
 * {@code half} outside of a vector. It also rejects a program whose value is a stream if a continuation of the stream
 * could not resume it: a consume whose state has no tuple form, see {@link TupleValues}, a consume whose element has no
 * tuple form if a continuation can hold the element, see {@link Activation#holdsElement}, a var whose type has no tuple
 * form, and a call site that is not deterministic, see {@link CallSite#isDeterministic()}.
 */
@API(API.Status.EXPERIMENTAL)
public final class ExecutableProgram {
    @Nonnull
    private final IResolvedProgramFragment program;
    @Nonnull
    private final ImmutableMap<IFunctionReferenceFragment, CallSite> callSites;
    @Nonnull
    private final TypeRepository typeRepository;
    /**
     * The Cascades type of each record type and each enum type of the program, so that a run does not convert types.
     */
    @Nonnull
    private final ImmutableMap<IType, Type> cascadesTypes;
    /**
     * The identities of the types that the program has computed so far, see {@link #typeIdentity}.
     */
    @Nonnull
    private final Map<IType, Long> typeIdentities = new ConcurrentHashMap<>();

    private ExecutableProgram(@Nonnull final IResolvedProgramFragment program,
                              @Nonnull final ImmutableMap<IFunctionReferenceFragment, CallSite> callSites,
                              @Nonnull final TypeRepository typeRepository,
                              @Nonnull final ImmutableMap<IType, Type> cascadesTypes) {
        this.program = program;
        this.callSites = callSites;
        this.typeRepository = typeRepository;
        this.cascadesTypes = cascadesTypes;
    }

    /**
     * Links a resolved program.
     *
     * @param program the program, after resolution, see {@link com.apple.foundationdb.record.ir.resolution.Resolution}
     * @return the executable program
     * @throws FrlIrLinkingException if linking cannot bind the program to the Java runtime
     * @throws IllegalArgumentException if a part of the code of the program is not resolved: a reference by name, a
     *         block, a closure, or a stream block of the kinds that checking creates
     */
    @Nonnull
    public static ExecutableProgram link(@Nonnull final IResolvedProgramFragment program) {
        final CodeScan scan = new CodeScan();
        scan.rewriteResolvedProgram(program);
        for (final IType stateType : scan.stateTypes) {
            if (!TupleValues.hasTupleForm(stateType)) {
                throw new FrlIrLinkingException("the state of a consume must have a tuple form, so that a continuation "
                        + "can hold it")
                        .addLogInfo("type", stateType.toString());
            }
        }
        for (final IType varType : scan.varTypes) {
            if (!TupleValues.hasTupleForm(varType)) {
                throw new FrlIrLinkingException("the type of a var must have a tuple form, so that a continuation can "
                        + "hold its value")
                        .addLogInfo("type", varType.toString());
            }
        }
        for (final IType elementType : scan.heldElementTypes) {
            if (!TupleValues.hasTupleForm(elementType)) {
                throw new FrlIrLinkingException("the element of a consume must have a tuple form if its value case can "
                        + "give a result before its end, so that a continuation can hold the element")
                        .addLogInfo("type", elementType.toString());
            }
        }
        final TypeRepository.Builder types = TypeRepository.newBuilder();
        final Map<IType, Type> cascadesTypes = new LinkedHashMap<>();
        final Set<IType> seen = new HashSet<>();
        for (final IType type : scan.types) {
            addTypes(type, types, cascadesTypes, seen);
        }
        final TypeRepository typeRepository = types.build();
        checkJavaMethods(scan.references);
        final ImmutableMap.Builder<IFunctionReferenceFragment, CallSite> callSites = ImmutableMap.builder();
        for (final IFunctionReferenceFragment reference : scan.references) {
            final CallSite callSite = initialize(reference, typeRepository);
            if (hasStreamValue(program) && !callSite.isDeterministic()) {
                throw new FrlIrLinkingException("a program whose value is a stream cannot call a function that is not "
                        + "deterministic, because a resume computes the results of the calls again")
                        .addLogInfo(LogMessageKeys.FUNCTION, reference.name());
            }
            callSites.put(reference, callSite);
        }
        return new ExecutableProgram(program, callSites.build(), typeRepository, ImmutableMap.copyOf(cascadesTypes));
    }

    /**
     * Runs the program once. A run reads from the record store in its transaction, as the execution of a Cascades
     * plan does.
     *
     * @param store the record store that the run reads from
     * @param evaluationContext the evaluation context, whose bindings the run uses; the run replaces its type
     *        repository with the type repository of the program
     * @param executeProperties the execute properties of the run
     * @return a future of the value of the program: the value of its last statement if that is an expression, and
     *         {@code null} otherwise
     */
    @Nonnull
    public CompletableFuture<Object> execute(@Nonnull final FDBRecordStoreBase<?> store,
                                             @Nonnull final EvaluationContext evaluationContext,
                                             @Nonnull final ExecuteProperties executeProperties) {
        return Activation.ofProgram(execution(store, evaluationContext, executeProperties), program).start();
    }

    /**
     * Runs a program whose value is a stream, and gives a cursor on the stream, as {@code executePlan} gives a cursor
     * on the results of a Cascades plan. The run of the program builds the stream and reads nothing, since a stream
     * block runs only as a cursor on its stream is read. So the work of the stream happens as the cursor is read.
     *
     * @param store the record store that the run reads from
     * @param evaluationContext the evaluation context, whose bindings the run uses; the run replaces its type
     *        repository with the type repository of the program
     * @param executeProperties the execute properties of the run
     * @return a cursor on the stream that the program gives
     * @throws IllegalArgumentException if the value of the program is not a stream
     */
    @Nonnull
    public RecordCursor<QueryResult> executeStream(@Nonnull final FDBRecordStoreBase<?> store,
                                                   @Nonnull final EvaluationContext evaluationContext,
                                                   @Nonnull final ExecuteProperties executeProperties) {
        return executeStream(store, evaluationContext, executeProperties, null);
    }

    /**
     * Runs a program whose value is a stream, and gives a cursor on the stream that starts after a result of an
     * earlier cursor, as {@code executePlan} does with a continuation. The run builds the stream again, which is cheap,
     * because building a stream reads nothing. The cursor then starts where the earlier cursor was after the result,
     * see {@link StreamValue#open}.
     *
     * @param store the record store that the run reads from
     * @param evaluationContext the evaluation context, whose bindings the run uses; the run replaces its type
     *        repository with the type repository of the program
     * @param executeProperties the execute properties of the run
     * @param continuation the bytes of the continuation of a result of an earlier cursor on the stream of the same
     *        program, or {@code null}, for a cursor from the start of the stream
     * @return a cursor on the stream that the program gives
     * @throws IllegalArgumentException if the value of the program is not a stream
     */
    @Nonnull
    public RecordCursor<QueryResult> executeStream(@Nonnull final FDBRecordStoreBase<?> store,
                                                   @Nonnull final EvaluationContext evaluationContext,
                                                   @Nonnull final ExecuteProperties executeProperties,
                                                   @Nullable final byte[] continuation) {
        Preconditions.checkArgument(hasStreamValue(program), "the value of the program must be a stream");
        final Execution execution = execution(store, evaluationContext, executeProperties);
        return new LazyCursor<>(Activation.ofProgram(execution, program)
                .start()
                .thenApply(stream -> ((StreamValue)Objects.requireNonNull(stream)).open(execution, continuation)),
                execution.executor());
    }

    /**
     * Returns whether the value of a program is a stream: whether its last statement is an expression of a stream
     * type.
     */
    private static boolean hasStreamValue(@Nonnull final IResolvedProgramFragment program) {
        final List<IStatementFragment> statements = program.statements();
        return !statements.isEmpty() && statements.get(statements.size() - 1) instanceof IExpressionFragment value
                && value.type() instanceof IStreamType;
    }

    /**
     * Creates the execution of one run of the program.
     */
    @Nonnull
    private Execution execution(@Nonnull final FDBRecordStoreBase<?> store,
                                @Nonnull final EvaluationContext evaluationContext,
                                @Nonnull final ExecuteProperties executeProperties) {
        return new Execution(this, store,
                EvaluationContext.forBindingsAndTypeRepository(evaluationContext.getBindings(), typeRepository),
                executeProperties);
    }

    /**
     * {@return the resolved program}
     */
    @Nonnull
    public IResolvedProgramFragment program() {
        return program;
    }

    /**
     * {@return the call sites of the program, by the reference of each specialization}
     */
    @Nonnull
    public Map<IFunctionReferenceFragment, CallSite> callSites() {
        return callSites;
    }

    /**
     * Returns the call site of a specialization.
     *
     * @param reference a reference to an extern function in the code of the program
     * @return the call site that linking created for the specialization of the reference
     */
    @Nonnull
    public CallSite callSite(@Nonnull final IFunctionReferenceFragment reference) {
        final CallSite callSite = callSites.get(reference);
        if (callSite == null) {
            throw new IllegalArgumentException("the code of the program must use the specialization");
        }
        return callSite;
    }

    /**
     * {@return the type repository, with a descriptor for every record type and every enum type of the program}
     */
    @Nonnull
    public TypeRepository typeRepository() {
        return typeRepository;
    }

    /**
     * Returns the Cascades type of a record type of the program, whose descriptor is in the type repository.
     */
    @Nonnull
    Type.Record cascadesRecordType(@Nonnull final IRecordType type) {
        final Type cascadesType = cascadesTypes.get(type);
        if (cascadesType == null) {
            throw new IllegalStateException("linking registers every record type of the program");
        }
        return (Type.Record)cascadesType;
    }

    /**
     * Returns an enum value at run time: the value of the enum descriptor of its type in the type repository, as a
     * field of a message holds it.
     */
    @Nonnull
    Descriptors.EnumValueDescriptor enumValue(@Nonnull final IEnumType type, @Nonnull final IEnumType.Value value) {
        final Type cascadesType = cascadesTypes.get(type);
        if (cascadesType == null) {
            throw new IllegalStateException("linking registers every enum type of the program");
        }
        return Objects.requireNonNull(typeRepository.getEnumDescriptor(cascadesType).findValueByNumber(value.number()));
    }

    /**
     * Checks that two extern functions call two Java methods, unless they are variants of one overloaded function,
     * whose variants share the method of the overloaded function. A Java method is named after its function, see
     * {@link JavaCoordinates#function}, and two functions of one name can differ in their labels, as
     * {@code lookup(key:)} and {@code lookup(_:)}. A {@code @java(method: …)} annotation then names a method for each
     * of them.
     *
     * @param references the references to extern functions of the program
     * @throws FrlIrLinkingException if two such functions call the same Java method
     */
    private static void checkJavaMethods(@Nonnull final Set<IFunctionReferenceFragment> references) {
        final Map<JavaCoordinates.Method, IFunctionDeclarationFragment> functions = new HashMap<>();
        for (final IFunctionReferenceFragment reference : references) {
            if (!(reference.function().orElse(null) instanceof IFunctionDeclarationFragment declaration)) {
                continue;
            }
            final Optional<JavaCoordinates.Method> method = JavaCoordinates.function(declaration);
            if (method.isEmpty()) {
                // the initialization of the call site reports the missing class
                continue;
            }
            final IFunctionDeclarationFragment other = functions.putIfAbsent(method.get(), declaration);
            if (other != null && !other.equals(declaration) && !areVariantsOfOneFunction(other, declaration)) {
                throw new FrlIrLinkingException("two extern functions that are not variants of one overloaded "
                        + "function call the same Java method; @java(method: …) names a method for each of them")
                        .addLogInfo(LogMessageKeys.FUNCTION, other.fullName() + ", " + declaration.fullName())
                        .addLogInfo("method", method.get().className() + "." + method.get().methodName());
            }
        }
    }

    /**
     * Returns whether two functions are variants of the same overloaded function.
     */
    private static boolean areVariantsOfOneFunction(@Nonnull final IFunctionDeclarationFragment first,
                                                    @Nonnull final IFunctionDeclarationFragment second) {
        return first.variant().isPresent() && second.variant().isPresent()
                && first.variant().get().overloadedFunction().equals(second.variant().get().overloadedFunction());
    }

    /**
     * Runs the initializer of the call site of a specialization.
     */
    @Nonnull
    private static CallSite initialize(@Nonnull final IFunctionReferenceFragment reference,
                                       @Nonnull final TypeRepository typeRepository) {
        if (!(reference.function().orElse(null) instanceof IFunctionDeclarationFragment declaration)) {
            throw new FrlIrLinkingException("lowering must replace each reference to a function that FRL-IR defines")
                    .addLogInfo(LogMessageKeys.FUNCTION, reference.name());
        }
        final JavaCoordinates.Method coordinates = JavaCoordinates.function(declaration).orElseThrow(() ->
                new FrlIrLinkingException("an extern function needs a @java annotation that names its class")
                        .addLogInfo(LogMessageKeys.FUNCTION, declaration.name()));
        final Method initializer = initializer(declaration, coordinates);
        final Object callSite;
        try {
            callSite = initializer.invoke(null, new Specialization(reference, typeRepository));
        } catch (final IllegalAccessException e) {
            throw linkingException("the initializer of a call site must be public", e, declaration, coordinates);
        } catch (final InvocationTargetException e) {
            throw linkingException("the initializer of a call site rejected its specialization", e.getCause(),
                    declaration, coordinates);
        }
        if (callSite == null) {
            throw linkingException("the initializer of a call site must return a call site", null, declaration,
                    coordinates);
        }
        return (CallSite)callSite;
    }

    /**
     * Finds the initializer of the call sites of an extern function: a public static method that takes a
     * {@link Specialization} and returns a {@link CallSite}.
     */
    @Nonnull
    private static Method initializer(@Nonnull final IFunctionDeclarationFragment declaration,
                                      @Nonnull final JavaCoordinates.Method coordinates) {
        final Class<?> javaClass;
        try {
            final ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
            javaClass = classLoader == null
                    ? Class.forName(coordinates.className())
                    : Class.forName(coordinates.className(), true, classLoader);
        } catch (final ClassNotFoundException e) {
            throw linkingException("the class of an extern function must exist", e, declaration, coordinates);
        }
        final Method method;
        try {
            method = javaClass.getMethod(coordinates.methodName(), Specialization.class);
        } catch (final NoSuchMethodException e) {
            throw linkingException("the class of an extern function must have a public initializer that takes a "
                    + "specialization", e, declaration, coordinates);
        }
        if (!Modifier.isStatic(method.getModifiers()) || !CallSite.class.isAssignableFrom(method.getReturnType())) {
            throw linkingException("the initializer of a call site must be static and return a call site", null,
                    declaration, coordinates);
        }
        return method;
    }

    @Nonnull
    private static RecordCoreException linkingException(@Nonnull final String message, @Nullable final Throwable cause,
                                                        @Nonnull final IFunctionDeclarationFragment declaration,
                                                        @Nonnull final JavaCoordinates.Method coordinates) {
        return new FrlIrLinkingException(message, cause)
                .addLogInfo(LogMessageKeys.FUNCTION, declaration.name())
                .addLogInfo("java_class", coordinates.className())
                .addLogInfo("java_method", coordinates.methodName());
    }

    /**
     * Returns the identity of a type, see {@link TypeIdentities}, which the program computes once for each type: the
     * tag of a member of a regular union.
     *
     * @param type a type without type parameters
     * @return the identity of the type
     */
    long typeIdentity(@Nonnull final IType type) {
        return typeIdentities.computeIfAbsent(type, TypeIdentities::identity);
    }

    /**
     * Registers the record types and the enum types in a type, and checks that each part of the type has a
     * representation at run time.
     */
    private static void addTypes(@Nonnull final IType type, @Nonnull final TypeRepository.Builder builder,
                                 @Nonnull final Map<IType, Type> cascadesTypes, @Nonnull final Set<IType> seen) {
        if (!seen.add(type)) {
            return;
        }
        if (type instanceof IPrimitiveType primitive) {
            if (primitive.kind() == IPrimitiveType.Kind.HALF) {
                throw new FrlIrLinkingException("a half has no representation at run time outside of a vector");
            }
        } else if (type instanceof IRecordType record) {
            for (final IRecordType.Field field : record.fields()) {
                addTypes(field.type(), builder, cascadesTypes, seen);
            }
            final Type cascadesType = cascadesType(record);
            builder.addTypeIfNeeded(cascadesType);
            cascadesTypes.put(record, cascadesType);
        } else if (type instanceof IEnumType) {
            final Type cascadesType = cascadesType(type);
            builder.addTypeIfNeeded(cascadesType);
            cascadesTypes.put(type, cascadesType);
        } else if (type instanceof IArrayType array) {
            addTypes(array.elementType(), builder, cascadesTypes, seen);
        } else if (type instanceof IStreamType stream) {
            addTypes(stream.elementType(), builder, cascadesTypes, seen);
        } else if (type instanceof IFunctionType function) {
            for (final IType parameterType : function.parameterTypes()) {
                addTypes(parameterType, builder, cascadesTypes, seen);
            }
            addTypes(function.resultType(), builder, cascadesTypes, seen);
        } else if (type instanceof IMetaType meta) {
            addTypes(meta.type(), builder, cascadesTypes, seen);
        } else if (type instanceof IGenericType) {
            throw new FrlIrLinkingException("the code of a program cannot have type parameters, since lowering "
                    + "replaces the functions that FRL-IR defines");
        } else if (type instanceof IUnionType union) {
            // a union value is a UnionValue at run time, and its member values need their own representations
            for (final IType member : union.memberTypes()) {
                addTypes(member, builder, cascadesTypes, seen);
            }
        } else if (type instanceof ITagType || type instanceof ITagsType) {
            // a token is a TagToken or a TagsToken at run time
            for (final IType part : IGenericType.parts(type)) {
                addTypes(part, builder, cascadesTypes, seen);
            }
        }
        // a vector and an extern type need no descriptor
    }

    @Nonnull
    private static Type cascadesType(@Nonnull final IType type) {
        try {
            return CascadesTypeConverter.toCascades(type);
        } catch (final RecordCoreException e) {
            throw new FrlIrLinkingException("a record type or an enum type of the program must have a Cascades type",
                    e);
        }
    }

    /**
     * Collects what linking needs from the code of a resolved program: the references to functions, and the types of
     * the expressions. The scan rewrites nothing. It rejects the parts that resolution replaces or drops, which a
     * resolved program can still hold if it was not created by resolution.
     */
    private static final class CodeScan extends FragmentRewriter {
        @Nonnull
        private final Set<IFunctionReferenceFragment> references = new LinkedHashSet<>();
        @Nonnull
        private final Set<IType> types = new LinkedHashSet<>();
        /**
         * The types of the states of the consumes, which a continuation holds in their tuple form.
         */
        @Nonnull
        private final Set<IType> stateTypes = new LinkedHashSet<>();
        /**
         * The element types of the consumes whose elements a continuation can hold, see
         * {@link Activation#holdsElement}.
         */
        @Nonnull
        private final Set<IType> heldElementTypes = new LinkedHashSet<>();
        /**
         * The types of the vars, which a continuation holds in their tuple form, see {@link IResolvedVarFragment}.
         */
        @Nonnull
        private final Set<IType> varTypes = new LinkedHashSet<>();

        @Nonnull
        @Override
        public IExpressionFragment rewriteExpression(@Nonnull final IExpressionFragment expression) {
            types.add(expression.type());
            return super.rewriteExpression(expression);
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
            references.add(reference);
            return reference;
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteVariableReference(@Nonnull final IVariableReferenceFragment reference) {
            throw new IllegalArgumentException("linking needs a resolved program, whose references have addresses");
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteLet(@Nonnull final ILetFragment let) {
            throw new IllegalArgumentException("linking needs a resolved program, whose statements name no variables");
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteVar(@Nonnull final IVarFragment var) {
            throw new IllegalArgumentException("linking needs a resolved program, whose statements name no variables");
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteAssignment(@Nonnull final IAssignmentFragment assignment) {
            throw new IllegalArgumentException("linking needs a resolved program, whose statements name no variables");
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteResolvedVar(@Nonnull final IResolvedVarFragment var) {
            // the type of a var can be a supertype of the type of its initial value, and a resume decodes the value in
            // the type of the var
            types.add(var.type());
            varTypes.add(var.type());
            return super.rewriteResolvedVar(var);
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteIfLet(@Nonnull final IIfLetFragment ifLet) {
            throw new IllegalArgumentException("linking needs a resolved program, whose statements name no variables");
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteFor(@Nonnull final IForFragment loop) {
            throw new IllegalArgumentException("linking needs a resolved program, whose statements name no variables");
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteConsume(@Nonnull final IConsumeFragment consume) {
            throw new IllegalArgumentException("linking needs a resolved program, whose statements name no variables");
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteResolvedConsume(@Nonnull final IResolvedConsumeFragment consume) {
            // the stopped case binds a reason also if no expression reads it, so the run needs the enum of the reasons
            types.add(IConsumeFragment.STOP_REASON_TYPE);
            // the type of the state can be a supertype of the type of its initial value, and a resume decodes the
            // state in the type of the state
            consume.stateType().ifPresent(stateType -> {
                types.add(stateType);
                stateTypes.add(stateType);
            });
            if (Activation.holdsElement(consume)) {
                heldElementTypes.add(consume.elementType());
            }
            return super.rewriteResolvedConsume(consume);
        }

        @Nonnull
        @Override
        protected IStatementFragment rewriteDeclaration(@Nonnull final IStatementFragment declaration) {
            throw new IllegalArgumentException("linking needs a resolved program, which has no declarations");
        }

        @Nonnull
        @Override
        public IBlockFragment rewriteBlock(@Nonnull final IBlockFragment block) {
            Preconditions.checkArgument(block instanceof IResolvedBlockFragment,
                    "linking needs a resolved program, whose blocks have their numbers of slots");
            return super.rewriteBlock(block);
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteClosure(@Nonnull final IClosureFragment closure) {
            throw new IllegalArgumentException("linking needs a resolved program, whose closures have captures");
        }

        @Nonnull
        @Override
        protected IExpressionFragment rewriteStreamBlock(@Nonnull final IStreamBlockFragment streamBlock) {
            throw new IllegalArgumentException("linking needs a resolved program, whose stream blocks have captures");
        }
    }
}
