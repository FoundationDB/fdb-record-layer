/*
 * ArraySortValue.java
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
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.planprotos.PArraySortValue;
import com.apple.foundationdb.record.planprotos.PValue;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.BuiltInFunction;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteOrderingPart;
import com.apple.foundationdb.record.query.plan.cascades.ConstrainedBoolean;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.SemanticException;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokens;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokensWithPrecedence;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.TupleOrdering;
import com.apple.foundationdb.tuple.TupleOrdering.Direction;
import com.google.auto.service.AutoService;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A value implementing {@code ARRAY_SORT()}, which returns the elements of its child array in sorted order. An array
 * of a primitive type is sorted by its elements, ascending. An array of a record type is sorted by its
 * {@link SortKey}s, each a field of the element type and a {@link Direction}.
 *
 * <p>Elements are ordered the way an index on the sort keys orders its entries: each key is compared by its tuple
 * encoding in its direction (see {@link TupleOrdering#pack}), and the keys are compared one after the other. So, for
 * instance, strings compare by their UTF-8 bytes. The sort is stable, so elements with equal keys keep their order.
 * A {@code NULL} array sorts to {@code NULL}.
 */
@API(API.Status.EXPERIMENTAL)
public class ArraySortValue extends AbstractValue implements ValueWithChild {
    private static final ObjectPlanHash BASE_HASH = new ObjectPlanHash("Array-Sort-Value");

    @Nonnull
    private final Value childValue;

    /**
     * The sort keys, which are empty for an array of a primitive type.
     */
    @Nonnull
    private final List<SortKey> sortKeys;

    public ArraySortValue(@Nonnull final Value childValue, @Nonnull final List<SortKey> sortKeys) {
        Verify.verify(childValue.getResultType().isArray());
        this.childValue = childValue;
        this.sortKeys = ImmutableList.copyOf(sortKeys);
    }

    @Nonnull
    public List<SortKey> getSortKeys() {
        return sortKeys;
    }

    @Nonnull
    @Override
    public List<? extends Value> computeChildren() {
        return List.of(childValue);
    }

    @Nonnull
    @Override
    public Value getChild() {
        return childValue;
    }

    @Nonnull
    @Override
    public ValueWithChild withNewChild(@Nonnull final Value rebasedChild) {
        return new ArraySortValue(rebasedChild, sortKeys);
    }

    @Nonnull
    @Override
    public Type getResultType() {
        return childValue.getResultType();
    }

    @Nullable
    @Override
    public <M extends Message> Object eval(@Nullable final FDBRecordStoreBase<M> store, @Nonnull final EvaluationContext context) {
        final Object childResult = childValue.eval(store, context);
        if (childResult == null) {
            return null;
        }
        // Encode every element's sort key once. The sort is stable, since the stream is ordered.
        return ((List<?>)childResult).stream()
                .map(element -> Map.entry(sortKeyOf(element), element))
                .sorted(Map.Entry.comparingByKey())
                .map(Map.Entry::getValue)
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Returns the sort key of an element, as a tuple that orders the way its packed form does: the element itself if it
     * is of a primitive type, which sorts it ascending, and the encoded sort keys otherwise.
     */
    @Nonnull
    private Tuple sortKeyOf(@Nonnull final Object element) {
        if (sortKeys.isEmpty()) {
            return Key.Evaluated.scalar(element).toTuple();
        }
        return Tuple.fromList(sortKeys.stream().map(sortKey -> sortKey.encode((Message)element)).toList());
    }

    @Override
    public int hashCodeWithoutChildren() {
        return PlanHashable.objectsPlanHash(PlanHashable.CURRENT_FOR_CONTINUATION, BASE_HASH, sortKeys);
    }

    @Override
    public int planHash(@Nonnull final PlanHashMode mode) {
        return PlanHashable.objectsPlanHash(mode, BASE_HASH, childValue, sortKeys);
    }

    @Nonnull
    @Override
    public ExplainTokensWithPrecedence explain(@Nonnull final Iterable<Supplier<ExplainTokensWithPrecedence>> explainSuppliers) {
        final ExplainTokens arguments =
                new ExplainTokens().addNested(Iterables.getOnlyElement(explainSuppliers).get().getExplainTokens());
        if (!sortKeys.isEmpty()) {
            arguments.addWhitespace().addKeyword("ORDER").addWhitespace().addKeyword("BY").addWhitespace()
                    .addSequence(() -> new ExplainTokens().addCommaAndWhiteSpace(), sortKeys.stream()
                            .map(sortKey -> new ExplainTokens().addToString(sortKey.fieldPath())
                                    .addWhitespace().addToString(sortKey.direction()))
                            .collect(ImmutableList.toImmutableList()));
        }
        return ExplainTokensWithPrecedence.of(new ExplainTokens().addFunctionCall("array_sort", arguments));
    }

    @Nonnull
    @Override
    public ConstrainedBoolean equalsWithoutChildren(@Nonnull final Value other) {
        return super.equalsWithoutChildren(other)
                .filter(ignored -> sortKeys.equals(((ArraySortValue)other).sortKeys));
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
    public PArraySortValue toProto(@Nonnull final PlanSerializationContext serializationContext) {
        final PArraySortValue.Builder builder = PArraySortValue.newBuilder()
                .setChildValue(childValue.toValueProto(serializationContext));
        for (final SortKey sortKey : sortKeys) {
            builder.addSortKeys(PArraySortValue.PSortKey.newBuilder()
                    .setFieldPath(sortKey.fieldPath().toProto(serializationContext))
                    .setDirection(OrderedBytesHelpers.toDirectionProto(sortKey.direction())));
        }
        return builder.build();
    }

    @Nonnull
    @Override
    public PValue toValueProto(@Nonnull PlanSerializationContext serializationContext) {
        return PValue.newBuilder().setArraySortValue(toProto(serializationContext)).build();
    }

    @Nonnull
    public static ArraySortValue fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                           @Nonnull final PArraySortValue arraySortValueProto) {
        final List<SortKey> sortKeys = arraySortValueProto.getSortKeysList().stream()
                .map(sortKeyProto -> new SortKey(
                        FieldValue.FieldPath.fromProto(serializationContext, sortKeyProto.getFieldPath()),
                        OrderedBytesHelpers.fromDirectionProto(sortKeyProto.getDirection())))
                .collect(ImmutableList.toImmutableList());
        return new ArraySortValue(
                Value.fromValueProto(serializationContext, Objects.requireNonNull(arraySortValueProto.getChildValue())),
                sortKeys);
    }

    /**
     * A sort key of {@code ARRAY_SORT()}: a field of the element type, which is of a primitive type, and the direction
     * to sort it in.
     *
     * @param fieldPath the path to the field, from the element
     * @param direction the direction to sort the field in
     */
    public record SortKey(@Nonnull FieldValue.FieldPath fieldPath, @Nonnull Direction direction) implements PlanHashable {
        /**
         * Encodes the field of the given element such that unsigned byte comparison sorts it in this key's direction.
         */
        @Nonnull
        private byte[] encode(@Nonnull final Message element) {
            final Object field = MessageHelpers.getFieldValueForFieldOrdinals(element, fieldPath.getFieldOrdinals());
            return TupleOrdering.pack(Key.Evaluated.scalar(field).toTuple(), direction);
        }

        @Override
        public int planHash(@Nonnull final PlanHashMode mode) {
            return PlanHashable.objectsPlanHash(mode, fieldPath, direction);
        }
    }

    /**
     * The {@code ARRAY_SORT(«array» [ORDER BY «field» [«direction»], …])} function. Its one argument is the array; the
     * sort keys are the call site's {@linkplain CallSiteArguments#getOrderingParts() ordering parts}, each a field of
     * the current element of the array, as {@link #sortKeyValue} makes them.
     */
    @AutoService(BuiltInFunction.class)
    public static class ArraySortFn extends BuiltInFunction<Value> {
        public ArraySortFn() {
            super("ARRAY_SORT", List.of(Type.any()), Type.any(),
                    (builtInFunction, arguments) -> fromArguments(arguments));
        }

        @Override
        public boolean supportsOrderingParts() {
            return true;
        }
    }

    /**
     * Returns the value a sort key of {@code ARRAY_SORT()} is passed as, in the call site's ordering parts: the field
     * of the current element of the array that the names lead to.
     *
     * @param arrayType the type of the array to sort
     * @param fieldNames the names along the field path of the sort key
     * @return the sort key as a field of {@link Quantifier#current()}
     * @throws SemanticException if the array is not an array of structs, or the names do not lead to a field of a
     *         primitive type
     */
    @Nonnull
    public static Value sortKeyValue(@Nonnull final Type arrayType, @Nonnull final List<String> fieldNames) {
        final Type elementType = recordElementType(arrayType);
        return FieldValue.ofFields(QuantifiedObjectValue.of(Quantifier.current(), elementType),
                resolveFieldPath(elementType, fieldNames));
    }

    @Nonnull
    private static Value fromArguments(@Nonnull final CallSiteArguments arguments) {
        final Value array = Iterables.getOnlyElement(arguments.getArgumentsList());
        final Type type = array.getResultType();
        if (!arguments.isOrdered()) {
            final Type elementType = elementType(type);
            checkArgument(isOrderable(elementType), "ARRAY_SORT() without ORDER BY requires an array of a primitive type",
                    LogMessageKeys.ACTUAL_TYPE, type);
            return new ArraySortValue(array, List.of());
        }
        final Type elementType = recordElementType(type);
        final ImmutableList.Builder<SortKey> sortKeys = ImmutableList.builder();
        for (final CallSiteOrderingPart orderingPart : arguments.getOrderingParts()) {
            // Resolved again against the array as it is passed, which is the one the sort keys apply to.
            Verify.verify(orderingPart.getValue() instanceof FieldValue, "sort key must be a field of the element");
            final List<String> fieldNames = ((FieldValue)orderingPart.getValue()).getFieldPath().getFieldAccessors().stream()
                    .map(FieldValue.ResolvedAccessor::getName)
                    .collect(ImmutableList.toImmutableList());
            sortKeys.add(new SortKey(resolveFieldPath(elementType, fieldNames),
                    orderingPart.getSortOrder().getTupleDirection()));
        }
        return new ArraySortValue(array, sortKeys.build());
    }

    @Nonnull
    private static Type elementType(@Nonnull final Type type) {
        checkArgument(type.isArray(), "unsupported argument type for ARRAY_SORT, expected an ARRAY",
                LogMessageKeys.ACTUAL_TYPE, type);
        return Objects.requireNonNull(((Type.Array)type).getElementType());
    }

    @Nonnull
    private static Type recordElementType(@Nonnull final Type type) {
        final Type elementType = elementType(type);
        checkArgument(elementType.isRecord(), "ARRAY_SORT() with ORDER BY requires an array of structs",
                LogMessageKeys.ACTUAL_TYPE, type);
        return elementType;
    }

    @Nonnull
    private static FieldValue.FieldPath resolveFieldPath(@Nonnull final Type elementType,
                                                         @Nonnull final List<String> fieldNames) {
        final FieldValue.FieldPath fieldPath;
        try {
            fieldPath = FieldValue.resolveFieldPath(elementType, fieldNames.stream()
                    .map(fieldName -> new FieldValue.Accessor(fieldName, -1))
                    .collect(ImmutableList.toImmutableList()));
        } catch (final SemanticException e) {
            throw new SemanticException(SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES,
                    "ARRAY_SORT() sort key is not a field of the array elements", e)
                    .addLogInfo(LogMessageKeys.FIELD_NAME, fieldNames);
        }
        checkArgument(isOrderable(fieldPath.getLastFieldType()), "ARRAY_SORT() sort key is not of a primitive type",
                LogMessageKeys.FIELD_NAME, fieldNames);
        return fieldPath;
    }

    /**
     * Returns whether values of the given type can be sorted, which is the case for the primitive types other than
     * vectors.
     */
    private static boolean isOrderable(@Nonnull final Type type) {
        return type.isPrimitive() && !type.isVector();
    }

    private static void checkArgument(final boolean condition, @Nonnull final String message,
                                      @Nonnull final LogMessageKeys key, @Nullable final Object value) {
        if (!condition) {
            throw SemanticException.newException(
                    SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES, message).addLogInfo(key, value);
        }
    }

    /**
     * Deserializer.
     */
    @AutoService(PlanDeserializer.class)
    public static class Deserializer implements PlanDeserializer<PArraySortValue, ArraySortValue> {
        @Nonnull
        @Override
        public Class<PArraySortValue> getProtoMessageClass() {
            return PArraySortValue.class;
        }

        @Nonnull
        @Override
        public ArraySortValue fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                        @Nonnull final PArraySortValue arraySortValueProto) {
            return ArraySortValue.fromProto(serializationContext, arraySortValueProto);
        }
    }
}
