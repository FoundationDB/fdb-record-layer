/*
 * ArrayConcatAggValue.java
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

package com.apple.foundationdb.record.query.plan.cascades.values;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.annotation.SpotBugsSuppressWarnings;
import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ObjectPlanHash;
import com.apple.foundationdb.record.PlanDeserializer;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.PlanSerializationContext;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordCursorProto;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.planprotos.PArrayConcatAggValue;
import com.apple.foundationdb.record.planprotos.PValue;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.BuiltInFunction;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.ConstrainedBoolean;
import com.apple.foundationdb.record.query.plan.cascades.NullableArrayTypeUtils;
import com.apple.foundationdb.record.query.plan.cascades.SemanticException;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.record.query.plan.cascades.typing.Typed;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokens;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokensWithPrecedence;
import com.google.auto.service.AutoService;
import com.google.common.base.Suppliers;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * An aggregate {@link Value} implementing {@code ARRAY_CONCAT_AGG()}, which concatenates the {@link Type.Array}-typed
 * values of its child expression across a group of rows into a single array of the same element type.
 *
 * <p>This implementation is <em>streaming-only</em>. It implements {@link StreamableAggregateValue}, but it is
 * intentionally not an {@link IndexableAggregateValue}, as there is no index type that materializes
 * {@code ARRAY_CONCAT_AGG()}.
 *
 * <p><b>Null treatment:</b> {@code NULL} input arrays are skipped. A group without any non-{@code NULL} input array
 * (i.e., an empty group or a group of only {@code NULL} arrays) aggregates to {@code NULL}, whereas a group whose
 * non-{@code NULL} input arrays are all empty aggregates to an empty array. The elements of the input arrays are
 * collected as they are. Note that an array cannot hold {@code NULL} elements currently (see Issue #3646), so an input
 * array carrying one is reported as an unsupported operation, as {@code ARRAY_AGG()} does.
 *
 * <p>{@code DISTINCT}, in-call {@code ORDER BY} and in-call {@code LIMIT} clauses are not supported.
 */
@API(API.Status.EXPERIMENTAL)
public class ArrayConcatAggValue extends AbstractValue implements AggregateValue, StreamableAggregateValue {
    private static final ObjectPlanHash BASE_HASH = new ObjectPlanHash("Array-Concat-Agg-Value");

    @Nonnull
    private final Value child;

    @Nonnull
    private final Supplier<Type.Array> resultTypeSupplier;

    /**
     * Constructs a value over the given child, which must be {@link Type.Array}-typed. The element type of the result
     * is the element type of the child.
     *
     * @param child the expression whose arrays are concatenated
     */
    public ArrayConcatAggValue(@Nonnull final Value child) {
        Verify.verify(child.getResultType() instanceof Type.Array);
        this.child = child;
        // Note: The result type is always nullable, since ARRAY_CONCAT_AGG() must yield a NULL array for an empty
        // group, or for a group of only NULL arrays.
        this.resultTypeSupplier = Suppliers.memoize(
                () -> new Type.Array(true, Verify.verifyNotNull(((Type.Array)child.getResultType()).getElementType())));
    }

    /**
     * Resolves the descriptor of the message the accumulator wraps its collected elements in for serialization. This is
     * the same nullable-array wrapper {@link ArrayAggValue} uses, resolved the same way from the plan-wide repository.
     *
     * @param typeRepository the plan-wide repository to resolve the wrapper type in
     * @param elementType the type of the collected elements
     * @return the descriptor of the wrapper message for {@code elementType}
     */
    @Nonnull
    private static Descriptors.Descriptor wrapperDescriptorIn(@Nonnull final TypeRepository typeRepository,
                                                             @Nonnull final Type elementType) {
        final Type.Record wrapperType = NullableArrayTypeUtils.wrapperTypeFor(elementType);
        return Verify.verifyNotNull(typeRepository.getMessageDescriptor(wrapperType));
    }

    @Nullable
    @Override
    public <M extends Message> Object eval(@Nullable final FDBRecordStoreBase<M> store,
                                           @Nonnull final EvaluationContext context) {
        throw new IllegalStateException("unable to eval an aggregation function with eval()");
    }

    /**
     * {@inheritDoc}
     *
     * <p>The “partial” for {@code ARRAY_CONCAT_AGG()} is simply the array to be concatenated for the current row.
     */
    @Nullable
    @Override
    public <M extends Message> Object evalToPartial(@Nonnull final FDBRecordStoreBase<M> store,
                                                    @Nonnull final EvaluationContext context) {
        return child.eval(store, context);
    }

    @Nonnull
    @Override
    public Accumulator createAccumulatorWithInitialState(
            @Nonnull final TypeRepository typeRepository,
            @Nullable final List<RecordCursorProto.AccumulatorState> initialState) {
        final Type elementType = getElementType();
        final Descriptors.Descriptor wrapperDescriptor = wrapperDescriptorIn(typeRepository, elementType);
        if (initialState == null) {
            return new ArrayConcatAccumulator(wrapperDescriptor, typeRepository, elementType);
        } else {
            Verify.verify(initialState.size() == 1);
            return new ArrayConcatAccumulator(wrapperDescriptor, typeRepository, elementType, initialState.get(0));
        }
    }

    @Nonnull
    private Type getElementType() {
        return Verify.verifyNotNull(resultTypeSupplier.get().getElementType());
    }

    /**
     * Returns the type of the resulting array. The array type is always <em>nullable</em>, since
     * {@code ARRAY_CONCAT_AGG()} returns {@code NULL} for a group without any non-{@code NULL} input array. Its element
     * type is the element type of the child.
     *
     * @return the type of the resulting array
     */
    @Nonnull
    @Override
    public Type getResultType() {
        return resultTypeSupplier.get();
    }

    @Nonnull
    @Override
    protected Iterable<? extends Value> computeChildren() {
        return ImmutableList.of(child);
    }

    @Nonnull
    @Override
    public ArrayConcatAggValue withChildren(final Iterable<? extends Value> newChildren) {
        Verify.verify(Iterables.size(newChildren) == 1);
        return new ArrayConcatAggValue(Iterables.get(newChildren, 0));
    }

    @Nonnull
    @Override
    public ExplainTokensWithPrecedence explain(
            @Nonnull final Iterable<Supplier<ExplainTokensWithPrecedence>> explainSuppliers) {
        return ExplainTokensWithPrecedence.of(new ExplainTokens().addFunctionCall("array_concat_agg",
                new ExplainTokens().addNested(Iterables.getOnlyElement(explainSuppliers).get().getExplainTokens())));
    }

    @Override
    public int hashCodeWithoutChildren() {
        return PlanHashable.objectsPlanHash(PlanHashable.CURRENT_FOR_CONTINUATION, BASE_HASH);
    }

    @Override
    public int planHash(@Nonnull final PlanHashMode mode) {
        return PlanHashable.objectsPlanHash(mode, BASE_HASH, child);
    }

    @Nonnull
    @Override
    public ConstrainedBoolean equalsWithoutChildren(@Nonnull final Value other) {
        return super.equalsWithoutChildren(other)
                .filter(ignored -> other instanceof ArrayConcatAggValue);
    }

    @Override
    public int hashCode() {
        return semanticHashCode();
    }

    @SuppressWarnings("EqualsWhichDoesntCheckParameterClass")
    @SpotBugsSuppressWarnings("EQ_UNUSUAL")
    @Override
    public boolean equals(final Object other) {
        return semanticEquals(other, AliasMap.emptyMap());
    }

    @Nonnull
    @Override
    public PArrayConcatAggValue toProto(@Nonnull final PlanSerializationContext serializationContext) {
        return PArrayConcatAggValue.newBuilder()
                .setChild(child.toValueProto(serializationContext))
                .build();
    }

    @Nonnull
    @Override
    public PValue toValueProto(@Nonnull final PlanSerializationContext serializationContext) {
        return PValue.newBuilder().setArrayConcatAggValue(toProto(serializationContext)).build();
    }

    @Nonnull
    public static ArrayConcatAggValue fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                                @Nonnull final PArrayConcatAggValue proto) {
        final Value child = Value.fromValueProto(serializationContext, Objects.requireNonNull(proto.getChild()));
        return new ArrayConcatAggValue(child);
    }

    /**
     * The {@code ARRAY_CONCAT_AGG(«array»)} aggregation function.
     */
    @AutoService(BuiltInFunction.class)
    public static class ArrayConcatAggFn extends BuiltInFunction<AggregateValue> {
        public ArrayConcatAggFn() {
            super("ARRAY_CONCAT_AGG", ImmutableList.of(new Type.Any()), ArrayConcatAggFn::encapsulate);
        }

        @Nonnull
        private static AggregateValue encapsulate(@Nonnull final BuiltInFunction<AggregateValue> builtInFunction,
                                                  @Nonnull final CallSiteArguments callSiteArguments) {
            final String functionName = builtInFunction.getFunctionName();
            final List<? extends Typed> arguments = callSiteArguments.getArgumentsList();
            Verify.verify(arguments.size() == 1);
            final Typed arg0 = arguments.get(0);
            final Type type0 = arg0.getResultType();
            // Reject an argument whose type cannot be determined, such as an untyped NULL.
            SemanticException.check(!type0.isUnresolved(),
                    SemanticException.ErrorCode.UNKNOWN_TYPE,
                    "Cannot resolve the argument type of " + functionName + "()");
            if (!(type0 instanceof Type.Array) || ((Type.Array)type0).getElementType() == null) {
                final SemanticException semanticException = SemanticException.newException(
                        SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES,
                        "unsupported argument type for " + functionName + ", expected an ARRAY");
                semanticException.addLogInfo(LogMessageKeys.FUNCTION, functionName,
                        LogMessageKeys.ACTUAL_TYPE, type0);
                throw semanticException;
            }
            return new ArrayConcatAggValue((Value)arg0);
        }
    }

    /**
     * Accumulator that appends the elements of each input array to a growing list. Partial state is serialized for
     * continuations the same way {@link ArrayAggValue}'s is: the collected elements are wrapped in a nullable-array
     * protobuf wrapper message whose bytes are stashed in the {@code bytes} slot of an
     * {@link RecordCursorProto.AccumulatorState}.
     *
     * <p>Unlike {@code ARRAY_AGG()}, a group may have seen rows yet still aggregate to {@code NULL} (if all its input
     * arrays are {@code NULL}). Such a group is carried across a continuation as a state without any values, so that
     * the aggregate cursor does not drop the group on resume (an empty {@link #getAccumulatorStates()} means “no
     * records”), and so that the states of sibling aggregates stay aligned.
     */
    static final class ArrayConcatAccumulator implements Accumulator {
        @Nonnull
        private final TypeRepository typeRepository;
        @Nonnull
        private final Type elementType;
        @Nonnull
        private final Descriptors.Descriptor wrapperDescriptor;
        @Nonnull
        private final Descriptors.FieldDescriptor valuesField;
        @Nonnull
        private final List<Object> elements;

        /**
         * Whether any input row, {@code NULL} array or not, was seen for the current group. A group that has not seen
         * any rows reports no state at all, which is how {@code AggregateCursor} recognizes an empty scan.
         */
        private boolean seenAnyRow;

        /**
         * Whether any non-{@code NULL} input array was seen for the current group. Only then does the group aggregate
         * to an array (possibly an empty one) rather than to {@code NULL}.
         */
        private boolean seenNonNullArray;

        ArrayConcatAccumulator(@Nonnull final Descriptors.Descriptor wrapperDescriptor,
                               @Nonnull final TypeRepository typeRepository,
                               @Nonnull final Type elementType) {
            this.typeRepository = typeRepository;
            this.elementType = elementType;
            this.wrapperDescriptor = wrapperDescriptor;
            this.valuesField = Verify.verifyNotNull(
                    wrapperDescriptor.findFieldByName(NullableArrayTypeUtils.getRepeatedFieldName()));
            this.elements = new ArrayList<>();
            this.seenAnyRow = false;
            this.seenNonNullArray = false;
        }

        /**
         * Creates an accumulator that resumes a group from the partial state carried in a continuation, as produced by
         * {@link #getAccumulatorStates()}. A state without any values denotes a group that has seen only {@code NULL}
         * arrays so far.
         */
        ArrayConcatAccumulator(@Nonnull final Descriptors.Descriptor wrapperDescriptor,
                               @Nonnull final TypeRepository typeRepository,
                               @Nonnull final Type elementType,
                               @Nonnull final RecordCursorProto.AccumulatorState initialState) {
            this(wrapperDescriptor, typeRepository, elementType);
            // Any restored state means the group had already seen at least one row.
            this.seenAnyRow = true;
            if (initialState.getStateList().isEmpty()) {
                return;
            }
            Verify.verify(initialState.getStateList().size() == 1);
            Verify.verify(initialState.getState(0).hasBytesState());
            try {
                final Message wrapper =
                        DynamicMessage.parseFrom(wrapperDescriptor, initialState.getState(0).getBytesState());
                @SuppressWarnings("unchecked")
                final List<Object> restored = (List<Object>)wrapper.getField(valuesField);
                this.elements.addAll(restored);
                this.seenNonNullArray = true;
            } catch (final InvalidProtocolBufferException e) {
                throw new RecordCoreException("unable to deserialize array_concat_agg accumulator state", e);
            }
        }

        /**
         * Appends the elements of the given array.
         *
         * @param currentObject the array whose elements to append, or {@code null}
         */
        @Override
        public void accumulate(@Nullable final Object currentObject) {
            seenAnyRow = true;
            if (currentObject == null) {
                return;
            }
            Verify.verify(currentObject instanceof Collection);
            seenNonNullArray = true;
            for (final Object element : (Collection<?>)currentObject) {
                SemanticException.check(element != null, SemanticException.ErrorCode.UNSUPPORTED,
                        "An ARRAY value cannot have NULL elements");
                // Use `deepCopyIfNeeded()` to ensure that the element will be held in its protobuf representation.
                elements.add(Verify.verifyNotNull(
                        RecordConstructorValue.deepCopyIfNeeded(typeRepository, elementType, element)));
            }
        }

        /**
         * Returns the concatenated elements as a plain {@link List}, which is how an array is represented at runtime,
         * or {@code null} if the group has not seen any non-{@code NULL} array.
         */
        @Nullable
        @Override
        public Object finish() {
            return seenNonNullArray ? ImmutableList.copyOf(elements) : null;
        }

        /**
         * Serializes the elements collected so far, so that the group can be resumed from a continuation.
         *
         * @return no state if the group has seen no rows, a state without values if it has seen only {@code NULL}
         *         arrays, and otherwise a state holding the collected elements
         */
        @Nonnull
        @Override
        public List<RecordCursorProto.AccumulatorState> getAccumulatorStates() {
            if (!seenAnyRow) {
                return List.of();
            }
            if (!seenNonNullArray) {
                return List.of(RecordCursorProto.AccumulatorState.getDefaultInstance());
            }
            final ByteString bytes
                    = MessageHelpers.wrapNullableArray(wrapperDescriptor, valuesField, elements).toByteString();
            return List.of(RecordCursorProto.AccumulatorState.newBuilder()
                    .addState(RecordCursorProto.OneOfTypedState.newBuilder().setBytesState(bytes))
                    .build());
        }
    }

    /**
     * Deserializer.
     */
    @AutoService(PlanDeserializer.class)
    public static class Deserializer implements PlanDeserializer<PArrayConcatAggValue, ArrayConcatAggValue> {
        @Nonnull
        @Override
        public Class<PArrayConcatAggValue> getProtoMessageClass() {
            return PArrayConcatAggValue.class;
        }

        @Nonnull
        @Override
        public ArrayConcatAggValue fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                             @Nonnull final PArrayConcatAggValue proto) {
            return ArrayConcatAggValue.fromProto(serializationContext, proto);
        }
    }
}
