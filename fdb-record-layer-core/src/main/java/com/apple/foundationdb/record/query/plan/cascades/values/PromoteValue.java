/*
 * PromoteValue.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2024 Apple Inc. and the FoundationDB project authors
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
import com.apple.foundationdb.record.planprotos.PArrayCoercionBiFunction;
import com.apple.foundationdb.record.planprotos.PCoercionBiFunction;
import com.apple.foundationdb.record.planprotos.PPrimitiveCoercionBiFunction;
import com.apple.foundationdb.record.planprotos.PPrimitiveCoercionBiFunction.PPhysicalOperator;
import com.apple.foundationdb.record.planprotos.PPromoteValue;
import com.apple.foundationdb.record.planprotos.PValue;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.NullableArrayTypeUtils;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokens;
import com.apple.foundationdb.record.query.plan.explain.ExplainTokensWithPrecedence;
import com.apple.foundationdb.record.query.plan.cascades.SemanticException;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.MessageHelpers.CoercionTrieNode;
import com.apple.foundationdb.record.query.plan.serialization.PlanSerialization;
import com.apple.foundationdb.record.util.ProtoUtils;
import com.apple.foundationdb.record.util.pair.NonnullPair;
import com.google.auto.service.AutoService;
import com.google.common.base.Suppliers;
import com.google.common.base.Verify;
import com.google.common.collect.BiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/**
 * A value that promotes an object of a type to an object of another type. Promotions in general agree with
 * promotions according to the SQL standard.
 */
@API(API.Status.EXPERIMENTAL)
public class PromoteValue extends AbstractValue implements CreatesDynamicTypesValue, ValueWithChild, Value.RangeMatchableValue {
    /**
     * This promotion map is defined based on the basic SQL promotion rules for standard SQL data types when
     * applied to our data model.
     */
    enum PhysicalOperator {
        INT_TO_LONG(Type.TypeCode.INT, Type.TypeCode.LONG, (descriptor, in) -> Long.valueOf((Integer)in)),
        INT_TO_FLOAT(Type.TypeCode.INT, Type.TypeCode.FLOAT, (descriptor, in) -> Float.valueOf((Integer)in)),
        INT_TO_DOUBLE(Type.TypeCode.INT, Type.TypeCode.DOUBLE, (descriptor, in) -> Double.valueOf((Integer)in)),
        LONG_TO_FLOAT(Type.TypeCode.LONG, Type.TypeCode.FLOAT, (descriptor, in) -> Float.valueOf((Long)in)),
        LONG_TO_DOUBLE(Type.TypeCode.LONG, Type.TypeCode.DOUBLE, (descriptor, in) -> Double.valueOf((Long)in)),
        FLOAT_TO_DOUBLE(Type.TypeCode.FLOAT, Type.TypeCode.DOUBLE, (descriptor, in) -> Double.valueOf((Float)in)),
        NULL_TO_INT(Type.TypeCode.NULL, Type.TypeCode.INT, (descriptor, in) -> null),
        NULL_TO_LONG(Type.TypeCode.NULL, Type.TypeCode.LONG, (descriptor, in) -> null),
        NULL_TO_FLOAT(Type.TypeCode.NULL, Type.TypeCode.FLOAT, (descriptor, in) -> null),
        NULL_TO_DOUBLE(Type.TypeCode.NULL, Type.TypeCode.DOUBLE, (descriptor, in) -> null),
        NULL_TO_BOOLEAN(Type.TypeCode.NULL, Type.TypeCode.BOOLEAN, (descriptor, in) -> null),
        NULL_TO_STRING(Type.TypeCode.NULL, Type.TypeCode.STRING, (descriptor, in) -> null),
        NULL_TO_ARRAY(Type.TypeCode.NULL, Type.TypeCode.ARRAY, (descriptor, in) -> null),
        NULL_TO_RECORD(Type.TypeCode.NULL, Type.TypeCode.RECORD, (descriptor, in) -> null),
        NONE_TO_ARRAY(Type.TypeCode.NONE, Type.TypeCode.ARRAY, (descriptor, in) -> in),
        NULL_TO_ENUM(Type.TypeCode.NULL, Type.TypeCode.ENUM, (descriptor, in) -> null),
        // TODO: remove, an explicit CAST should be used instead.
        STRING_TO_ENUM(Type.TypeCode.STRING, Type.TypeCode.ENUM, ((descriptor, in) -> stringToEnumValue((Descriptors.EnumDescriptor)descriptor, (String)in))),
        STRING_TO_UUID(Type.TypeCode.STRING, Type.TypeCode.UUID, ((descriptor, in) -> stringToUuidValue((String) in))),
        NULL_TO_BYTES(Type.TypeCode.NULL, Type.TypeCode.BYTES, (descriptor, in) -> null),
        NULL_TO_VECTOR(Type.TypeCode.NULL, Type.TypeCode.VECTOR, (descriptor, in) -> null),
        NULL_TO_VERSION(Type.TypeCode.NULL, Type.TypeCode.VERSION, (descriptor, in) -> null),
        NULL_TO_UUID(Type.TypeCode.NULL, Type.TypeCode.UUID, (descriptor, in) -> null)
        ;

        @Nonnull
        private static final Supplier<BiMap<PhysicalOperator, PPhysicalOperator>> protoEnumBiMapSupplier =
                Suppliers.memoize(() -> PlanSerialization.protoEnumBiMap(PhysicalOperator.class, PPhysicalOperator.class));

        @Nonnull
        private final Type.TypeCode from;
        @Nonnull
        private final Type.TypeCode to;
        @Nonnull
        private final BiFunction<Descriptors.GenericDescriptor, Object, Object> promotionFunction;

        PhysicalOperator(@Nonnull final Type.TypeCode from, @Nonnull final Type.TypeCode to,
                         @Nonnull final BiFunction<Descriptors.GenericDescriptor, Object, Object> promotionFunction) {
            this.from = from;
            this.to = to;
            this.promotionFunction = promotionFunction;
        }

        @Nonnull
        public Type.TypeCode getFrom() {
            return from;
        }

        @Nonnull
        public Type.TypeCode getTo() {
            return to;
        }

        @Nonnull
        public BiFunction<Descriptors.GenericDescriptor, Object, Object> getPromotionFunction() {
            return promotionFunction;
        }

        public Object apply(@Nullable final Descriptors.GenericDescriptor descriptor, @Nullable Object in) {
            return promotionFunction.apply(descriptor, in);
        }

        @Nonnull
        @SuppressWarnings("unused")
        public PPhysicalOperator toProto(@Nonnull final PlanSerializationContext serializationContext) {
            return Objects.requireNonNull(getProtoEnumBiMap().get(this));
        }

        @Nonnull
        @SuppressWarnings("unused")
        public static PhysicalOperator fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                                 @Nonnull PPhysicalOperator physicalOperatorProto) {
            return Objects.requireNonNull(getProtoEnumBiMap().inverse().get(physicalOperatorProto));
        }

        @Nonnull
        public static Descriptors.EnumValueDescriptor stringToEnumValue(Descriptors.EnumDescriptor enumDescriptor, String value) {
            Descriptors.EnumValueDescriptor maybeValue = null;
            for (Descriptors.EnumValueDescriptor valueDescriptor : enumDescriptor.getValues()) {
                if (ProtoUtils.toUserIdentifier(valueDescriptor.getName()).equals(value)) {
                    maybeValue = valueDescriptor;
                    break;
                }
            }
            SemanticException.check(maybeValue != null, SemanticException.ErrorCode.INVALID_ENUM_VALUE, value);
            return Objects.requireNonNull(maybeValue);
        }

        public static UUID stringToUuidValue(String value) {
            try {
                return UUID.fromString(value);
            } catch (IllegalArgumentException ex) {
                SemanticException.fail(SemanticException.ErrorCode.INVALID_UUID_VALUE, value);
            }
            // won't happen
            return null;
        }

        @Nonnull
        private static BiMap<PhysicalOperator, PPhysicalOperator> getProtoEnumBiMap() {
            return protoEnumBiMapSupplier.get();
        }
    }

    private static final Map<NonnullPair<Type.TypeCode, Type.TypeCode>, PhysicalOperator> PROMOTION_MAP;

    static {
        final var mapBuilder = ImmutableMap.<NonnullPair<Type.TypeCode, Type.TypeCode>, PhysicalOperator>builder();
        for (final var operator : PhysicalOperator.values()) {
            mapBuilder.put(NonnullPair.of(operator.getFrom(), operator.getTo()), operator);
        }
        PROMOTION_MAP = mapBuilder.build();
    }

    /**
     * The hash value of this expression.
     */
    private static final ObjectPlanHash BASE_HASH = new ObjectPlanHash("Promote-Value");

    /**
     * The child expression.
     */
    @Nonnull
    private final Value inValue;

    /**
     * The type that {@code inValue} should be promoted to.
     */
    @Nonnull
    private final Type promoteToType;

    /**
     * The target type to look up in the {@link com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository}
     * to retrieve the target {@link com.google.protobuf.Descriptors.Descriptor} for use in coercion.
     */
    @Nonnull
    private final Supplier<Type> targetTypeForDescriptorLookupSupplier;

    @Nullable
    private final CoercionTrieNode promotionTrie;

    /**
     * Constructs a new {@link PromoteValue} instance. Note that the actual promotion that is carried out is viewed
     * as a <em>treatment</em> of an object of a type as an object of another type without loss of information. On the
     * Java level, the promotion carried out usually implies the conversion of an object to another object (of another
     * java type).
     *
     * @param inValue the child expression
     * @param promoteToType the type to promote to
     * @param promotionTrie the promotion trie defining the actual promotion of the object
     */
    public PromoteValue(@Nonnull final Value inValue, @Nonnull final Type promoteToType, @Nullable final CoercionTrieNode promotionTrie) {
        this.inValue = inValue;
        this.promoteToType = promoteToType;
        this.targetTypeForDescriptorLookupSupplier = Suppliers.memoize(this::computeTargetTypeForDescriptorLookup);
        this.promotionTrie = promotionTrie;
    }

    @Nonnull
    @Override
    public Value getChild() {
        return inValue;
    }

    @Nonnull
    @Override
    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    public PromoteValue withNewChild(@Nonnull final Value newChild) {
        if (getChild() == newChild) {
            return this;
        }
        return new PromoteValue(newChild, promoteToType, promotionTrie);
    }

    @Nullable
    @Override
    public <M extends Message> Object eval(@Nullable final FDBRecordStoreBase<M> store,
                                           @Nonnull final EvaluationContext context) {
        final Object result = inValue.eval(store, context);
        if (result == null) {
            return null;
        }

        if (promotionTrie == null) {
            return result;
        }

        return NullableArrayTypeUtils.unwrapIfArray(
                MessageHelpers.coerceObject(promotionTrie,
                        promoteToType,
                        findTargetDescriptor(context),
                        inValue.getResultType(),
                        result),
                promoteToType);
    }

    @Nonnull
    private Type computeTargetTypeForDescriptorLookup() {
        if (!promoteToType.isArray()) {
            return promoteToType;
        }

        final var elementType = Objects.requireNonNull(((Type.Array)promoteToType).getElementType());
        // Nested arrays and erased array types are not supported.
        Verify.verify(!elementType.isArray());
        if (promoteToType.isNotNullable()) {
            return elementType;
        }
        return NullableArrayTypeUtils.wrapperTypeFor(elementType);
    }

    @Nullable
    private Descriptors.GenericDescriptor findTargetDescriptor(@Nonnull final EvaluationContext context) {
        final Descriptors.GenericDescriptor genericDescriptor;
        final Type targetType = targetTypeForDescriptorLookupSupplier.get();

        // If the promoteToType is an array, targetTypeForDescriptorLookupSupplier will return the underlying element
        // type (which can't be an array type) or a wrapper record type if the array type is nullable.
        if (targetType.isPrimitive() || targetType.isUuid()) {
            genericDescriptor = null;
        } else if (targetType.isEnum()) {
            genericDescriptor = context.getTypeRepository().getEnumDescriptor(targetType);
        } else {
            Verify.verify(targetType.isRecord());
            genericDescriptor = context.getTypeRepository().getMessageDescriptor(targetType);
        }
        return genericDescriptor;
    }

    @Nonnull
    @Override
    public Type getResultType() {
        return promoteToType;
    }

    @Nonnull
    @Override
    protected Iterable<? extends Value> computeChildren() {
        return ImmutableList.of(getChild());
    }

    @Override
    public boolean canResultInType(@Nonnull final Type type) {
        return isPromotable(inValue.getResultType(), type);
    }

    @Nonnull
    @Override
    public Value with(@Nonnull final Type type) {
        Verify.verify(canResultInType(type));
        return PromoteValue.inject(inValue, type);
    }

    @Override
    public int hashCodeWithoutChildren() {
        return PlanHashable.objectsPlanHash(PlanHashable.CURRENT_FOR_CONTINUATION, BASE_HASH, promoteToType);
    }

    @Override
    public int planHash(@Nonnull final PlanHashMode mode) {
        return PlanHashable.objectsPlanHash(mode, BASE_HASH, inValue, promoteToType);
    }

    @Nonnull
    @Override
    public ExplainTokensWithPrecedence explain(@Nonnull final Iterable<Supplier<ExplainTokensWithPrecedence>> explainSuppliers) {
        final var in = Iterables.getOnlyElement(explainSuppliers).get();
        return ExplainTokensWithPrecedence.of(new ExplainTokens().addFunctionCall("promote",
                in.getExplainTokens().addWhitespace().addKeyword("AS").addWhitespace()
                        .addNested(promoteToType.describe())));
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
    public PPromoteValue toProto(@Nonnull final PlanSerializationContext serializationContext) {
        final PPromoteValue.Builder builder =
                PPromoteValue.newBuilder()
                        .setInValue(inValue.toValueProto(serializationContext))
                        .setPromoteToType(promoteToType.toTypeProto(serializationContext));
        if (promotionTrie != null) {
            builder.setPromotionTrie(promotionTrie.toProto(serializationContext));
        }
        return builder.build();
    }

    @Nonnull
    @Override
    public PValue toValueProto(@Nonnull final PlanSerializationContext serializationContext) {
        return PValue.newBuilder().setPromoteValue(toProto(serializationContext)).build();
    }

    @Nonnull
    public static PromoteValue fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                         @Nonnull final PPromoteValue promoteValueProto) {
        final var inValue = Value.fromValueProto(serializationContext, Objects.requireNonNull(promoteValueProto.getInValue()));
        final var promoteToType = Type.fromTypeProto(serializationContext, Objects.requireNonNull(promoteValueProto.getPromoteToType()));
        final CoercionTrieNode promotionTrie;
        if (promoteValueProto.hasPromotionTrie()) {
            promotionTrie = CoercionTrieNode.fromProto(serializationContext, Objects.requireNonNull(promoteValueProto.getPromotionTrie()));
        } else {
            promotionTrie = null;
        }
        return new PromoteValue(inValue, promoteToType, promotionTrie);
    }

    @Nullable
    public static CoercionTrieNode computePromotionsTrie(@Nonnull final Type targetType,
                                                         @Nonnull Type currentType,
                                                         @Nullable final MessageHelpers.TransformationTrieNode transformationsTrie) {
        if (targetType.getTypeCode() == Type.TypeCode.ANY) {
            return null;
        }

        if (transformationsTrie != null && transformationsTrie.getValue() != null) {
            currentType = transformationsTrie.getValue().getResultType();
        }

        if (currentType.isPrimitive()) {
            if (!isPromotionNeeded(currentType, targetType)) {
                return null;
            }
            // this is definitely a leaf; and we need to promote
            final var physicalOperator = resolvePhysicalOperator(currentType, targetType);
            SemanticException.check(physicalOperator != null, SemanticException.ErrorCode.INCOMPATIBLE_TYPE);
            return new CoercionTrieNode(new PrimitiveCoercionBiFunction(physicalOperator), null);
        }

        // NONE is the type of the untyped empty array `[]`. Like a primitive, this is a leaf case that handles the
        // promotion via a single physical operator (NONE_TO_ARRAY).
        if (currentType.isNone()) {
            final var physicalOperator = resolvePhysicalOperator(currentType, targetType);
            SemanticException.check(physicalOperator != null, SemanticException.ErrorCode.INCOMPATIBLE_TYPE);
            return new CoercionTrieNode(new PrimitiveCoercionBiFunction(physicalOperator), null);
        }

        Verify.verify(targetType.getTypeCode() == currentType.getTypeCode());

        if (currentType.isUuid()) {
            return null;
        }

        if (currentType.isEnum()) {
            SemanticException.check(currentType.withNullability(false).equals(targetType.withNullability(false)),
                    SemanticException.ErrorCode.INCOMPATIBLE_TYPE);
            return null;
        }

        if (currentType.isArray()) {
            final var targetArrayType = (Type.Array)targetType;
            final var currentArrayType = (Type.Array)currentType;
            final var targetElementType = Verify.verifyNotNull(targetArrayType.getElementType());
            final var currentElementType = Verify.verifyNotNull(currentArrayType.getElementType());
            final var elementsTrie = computePromotionsTrie(targetElementType, currentElementType, null);
            if (elementsTrie == null && currentType.isNullable() == targetType.isNullable()) {
                return null;
            }
            return new CoercionTrieNode(new ArrayCoercionBiFunction(currentArrayType, targetArrayType, elementsTrie),
                    elementsTrie == null ? null : ImmutableMap.of(-1, elementsTrie));
        }

        Verify.verify(currentType.isRecord());
        final var targetRecordType = (Type.Record)targetType;
        final var currentRecordType = (Type.Record)currentType;
        SemanticException.check(targetRecordType.getFields().size() == currentRecordType.getFields().size(), SemanticException.ErrorCode.INCOMPATIBLE_TYPE);

        final var targetFields = targetRecordType.getFields();
        final var currentFields = currentRecordType.getFields();

        final var transformationsChildrenMap = transformationsTrie == null ? null : transformationsTrie.getChildrenMap();
        final var childrenMapBuilder = ImmutableMap.<Integer, CoercionTrieNode>builder();
        for (int i = 0; i < targetFields.size(); i++) {
            final var targetField = targetFields.get(i);
            final var currentField = currentFields.get(i);

            final var transformationsFieldTrie = transformationsChildrenMap == null ? null : transformationsChildrenMap.get(i);
            final var fieldTrie = computePromotionsTrie(targetField.getFieldType(), currentField.getFieldType(), transformationsFieldTrie);
            if (fieldTrie != null) {
                childrenMapBuilder.put(i, fieldTrie);
            }
        }
        final var childrenMap = childrenMapBuilder.build();
        return childrenMap.isEmpty() ? null : new CoercionTrieNode(null, childrenMap);
    }

    /**
     * Wraps a {@link PromoteValue} instance around {@code inValue} if necessary.
     *
     * <p>{@code inject()} is idempotent and does not modify the value if its result is already the desired type.
     *
     * @param inValue the value to promote
     * @param promoteToType the target type to promote to
     * @return a value with result type {@code promoteToType}
     */
    @Nonnull
    public static Value inject(@Nonnull final Value inValue, @Nonnull final Type promoteToType) {
        final Type inType = inValue.getResultType();
        if (inType.equals(promoteToType)) {
            return inValue;
        }
        if (inValue.canResultInType(promoteToType)) {
            return inValue.with(promoteToType);
        }
        final CoercionTrieNode promotionTrie = computePromotionsTrie(promoteToType, inType, null);
        return new PromoteValue(inValue, promoteToType, promotionTrie);
    }

    /**
     * Whether the provided type can be promoted to another type.
     *
     * <p>This function returns {@code true} in cases where a promotion is not actually needed, for example
     * if both types are equal. Use {@link #isPromotionNeeded} to check if the promotion is actually needed.
     *
     * @param inType The source type of the promotion
     * @param promoteToType The target type of the promotion
     * @return {@code true} if the types can be promoted (regardless of whether it is needed or not), {@code false} if
     *         the types are incompatible.
     */
    public static boolean isPromotable(@Nonnull final Type inType, @Nonnull final Type promoteToType) {
        if (promoteToType.isAny()) {
            return true;
        }

        if (resolvePhysicalOperator(inType, promoteToType) != null) {
            return true;
        }

        if (inType.isRecord() && promoteToType.isRecord()) {
            return isRecordTypePromotable((Type.Record)inType, (Type.Record)promoteToType);
        }

        if (inType.isArray() && promoteToType.isArray()) {
            final var inArray = (Type.Array)inType;
            final var promoteToArray = (Type.Array)promoteToType;
            if (inArray.isErased() || promoteToArray.isErased()) {
                return false;
            }
            return isPromotable(Verify.verifyNotNull(inArray.getElementType()),
                    Verify.verifyNotNull(promoteToArray.getElementType()));
        }

        // There is no specific operator for the input types, so the only allowed promotion is a change in nullability.
        return inType.nullable().equals(promoteToType.nullable());
    }

    private static boolean isRecordTypePromotable(@Nonnull final Type.Record inType, @Nonnull final Type.Record promoteToType) {
        if (inType.isNamed() && promoteToType.isNamed() &&
                !Objects.equals(inType.getName(), promoteToType.getName())) {
            return false;
        }
        final var inTypeFields = inType.getFields();
        final var promoteToTypeFields = promoteToType.getFields();

        if (inTypeFields.size() != promoteToTypeFields.size()) {
            return false;
        }

        for (int i = 0; i < inTypeFields.size(); i++) {
            final var inField = inTypeFields.get(i);
            final var toField = promoteToTypeFields.get(i);

            // If the input field is named, it shouldn't be promoted to a field with a different name, but it is allowed
            // to remove the name by promoting it to an unnamed field.
            if (inField.isNamed() && toField.isNamed() && !inField.getFieldName().equals(toField.getFieldName())) {
                return false;
            }

            final var inFieldType = inField.getFieldType();
            final var toFieldType = toField.getFieldType();
            if (!isPromotable(inFieldType, toFieldType)) {
                return false;
            }
        }

        return true;
    }

    @Nullable
    static PhysicalOperator resolvePhysicalOperator(@Nonnull final Type inType, @Nonnull final Type promoteToType) {
        return PROMOTION_MAP.get(NonnullPair.of(inType.getTypeCode(), promoteToType.getTypeCode()));
    }

    /**
     * Whether the provided type needs to be promoted to the target type.
     *
     * <p>This function assumes that the provided input type can be promoted to the provided target type and throws
     * an exception otherwise. You can use {@link #isPromotable(Type, Type)} to check this before calling this function.
     *
     * @param inType The source type of the promotion
     * @param promoteToType The target type of the promotion
     * @return {@code true} if the promotion is needed (i.e. the types are not binary compatible), {@code false}
     *         otherwise.
     */
    public static boolean isPromotionNeeded(@Nonnull final Type inType, @Nonnull final Type promoteToType) {
        if (promoteToType.getTypeCode() == Type.TypeCode.ANY) {
            return false;
        }

        if (inType.isNull()) {
            return true;
        }

        if (inType.isNone()) {
            return true;
        }

        if (inType.equals(promoteToType)) {
            return false;
        }

        if (inType.isArray() && promoteToType.isArray()) {
            final var inArray = (Type.Array)inType;
            final var promoteToArray = (Type.Array)promoteToType;
            SemanticException.check(!inArray.isErased() && !promoteToArray.isErased(), SemanticException.ErrorCode.INCOMPATIBLE_TYPE);
            return isPromotionNeeded(Verify.verifyNotNull(inArray.getElementType()), Verify.verifyNotNull(promoteToArray.getElementType()));
        }

        if (inType.isRecord() && promoteToType.isRecord()) {
            var promotionNeeded = false;
            final List<Type.Record.Field> inTypeFields = Objects.requireNonNull(((Type.Record) inType).getFields());
            final List<Type.Record.Field> promoteToTypeFields = Objects.requireNonNull(((Type.Record) promoteToType).getFields());
            SemanticException.check(inTypeFields.size() == promoteToTypeFields.size(),
                    SemanticException.ErrorCode.INCOMPATIBLE_TYPE);
            for (int i = 0; i < inTypeFields.size(); i++) {
                final var inTypeField = inTypeFields.get(i);
                final var promoteToTypeField = promoteToTypeFields.get(i);
                // If the field type, name or index are different a promotion is needed.
                if (isPromotionNeeded(inTypeField.getFieldType(), promoteToTypeField.getFieldType())
                        || !inTypeField.getFieldNameOptional().equals(promoteToTypeField.getFieldNameOptional())
                        || !inTypeField.getFieldIndexOptional().equals(promoteToTypeField.getFieldIndexOptional())) {
                    promotionNeeded = true;
                }
            }
            return promotionNeeded;
        }

        if (inType.isVector() && promoteToType.isVector()) {
            final var inVectorType = (Type.Vector)inType;
            final var promoteToVectorType = (Type.Vector)promoteToType;
            SemanticException.check(inVectorType.nullable().equals(promoteToVectorType.nullable()), SemanticException.ErrorCode.INCOMPATIBLE_TYPE);
            return false;
        }

        SemanticException.check((inType.isPrimitive() || inType.isEnum() || inType.isUuid()) &&
                (promoteToType.isPrimitive() || promoteToType.isEnum() || promoteToType.isUuid()), SemanticException.ErrorCode.INCOMPATIBLE_TYPE);
        return inType.getTypeCode() != promoteToType.getTypeCode();
    }

    /**
     * A coercion function for primitive types.
     */
    public static final class PrimitiveCoercionBiFunction implements MessageHelpers.CoercionBiFunction {
        @Nonnull
        private final PhysicalOperator operator;

        private PrimitiveCoercionBiFunction(@Nonnull final PhysicalOperator operator) {
            this.operator = operator;
        }

        @Override
        public Object apply(final Descriptors.GenericDescriptor targetDescriptor, final Object current) {
            return operator.apply(targetDescriptor, current);
        }

        @Override
        public int hashCode() {
            return Objects.hash(operator.name());
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof PrimitiveCoercionBiFunction)) {
                return false;
            }
            final PrimitiveCoercionBiFunction that = (PrimitiveCoercionBiFunction)o;
            return operator == that.operator;
        }

        @Override
        public int planHash(@Nonnull final PlanHashMode hashMode) {
            return PlanHashable.objectsPlanHash(hashMode, operator);
        }

        @Nonnull
        @Override
        public PPrimitiveCoercionBiFunction toProto(@Nonnull final PlanSerializationContext serializationContext) {
            return PPrimitiveCoercionBiFunction.newBuilder()
                    .setOperator(operator.toProto(serializationContext))
                    .build();
        }

        @Nonnull
        @Override
        public PCoercionBiFunction toCoercionBiFunctionProto(@Nonnull final PlanSerializationContext serializationContext) {
            return PCoercionBiFunction.newBuilder().setPrimitiveCoercionBiFunction(toProto(serializationContext)).build();
        }

        @Nonnull
        public static PrimitiveCoercionBiFunction fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                                            @Nonnull final PPrimitiveCoercionBiFunction primitiveCoercionBiFunctionProto) {
            return new PrimitiveCoercionBiFunction(PhysicalOperator.fromProto(serializationContext,
                    Objects.requireNonNull(primitiveCoercionBiFunctionProto.getOperator())));
        }

        /**
         * Deserializer.
         */
        @AutoService(PlanDeserializer.class)
        public static class Deserializer implements PlanDeserializer<PPrimitiveCoercionBiFunction, PrimitiveCoercionBiFunction> {
            @Nonnull
            @Override
            public Class<PPrimitiveCoercionBiFunction> getProtoMessageClass() {
                return PPrimitiveCoercionBiFunction.class;
            }

            @Nonnull
            @Override
            public PrimitiveCoercionBiFunction fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                                         @Nonnull final PPrimitiveCoercionBiFunction primitiveCoercionBiFunctionProto) {
                return PrimitiveCoercionBiFunction.fromProto(serializationContext, primitiveCoercionBiFunctionProto);
            }
        }
    }

    /**
     * Coercion function for arrays.
     */
    public static class ArrayCoercionBiFunction implements MessageHelpers.CoercionBiFunction {
        @Nonnull
        private final Type.Array fromArrayType;
        @Nonnull
        private final Type.Array toArrayType;

        @Nullable
        private final CoercionTrieNode elementsTrie;

        public ArrayCoercionBiFunction(@Nonnull final Type.Array fromArrayType, @Nonnull final Type.Array toArrayType,
                                       @Nullable final CoercionTrieNode elementsTrie) {
            this.fromArrayType = fromArrayType;
            this.toArrayType = toArrayType;
            this.elementsTrie = elementsTrie;
        }

        @Override
        public Object apply(final Descriptors.GenericDescriptor targetDescriptor, final Object current) {
            return MessageHelpers.coerceArray(toArrayType, fromArrayType, targetDescriptor, elementsTrie, current);
        }

        @Override
        public int hashCode() {
            return Objects.hash(fromArrayType, toArrayType, elementsTrie);
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ArrayCoercionBiFunction)) {
                return false;
            }
            final ArrayCoercionBiFunction that = (ArrayCoercionBiFunction)o;
            return Objects.equals(fromArrayType, that.fromArrayType) &&
                    Objects.equals(toArrayType, that.toArrayType) &&
                    Objects.equals(elementsTrie, that.elementsTrie);
        }

        @Override
        public int planHash(@Nonnull final PlanHashMode hashMode) {
            return PlanHashable.objectsPlanHash(hashMode, fromArrayType, toArrayType, elementsTrie);
        }

        @Nonnull
        @Override
        public PArrayCoercionBiFunction toProto(@Nonnull final PlanSerializationContext serializationContext) {
            final PArrayCoercionBiFunction.Builder builder = PArrayCoercionBiFunction.newBuilder();
            builder.setFromArrayType(fromArrayType.toTypeProto(serializationContext));
            builder.setToArrayType(toArrayType.toTypeProto(serializationContext));
            if (elementsTrie != null) {
                builder.setElementsTrie(elementsTrie.toProto(serializationContext));
            }
            return builder.build();
        }

        @Nonnull
        @Override
        public PCoercionBiFunction toCoercionBiFunctionProto(@Nonnull final PlanSerializationContext serializationContext) {
            return PCoercionBiFunction.newBuilder().setArrayCoercionBiFunction(toProto(serializationContext)).build();
        }

        @Nonnull
        public static ArrayCoercionBiFunction fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                                        @Nonnull final PArrayCoercionBiFunction arrayCoercionBiFunctionProto) {
            final Type.Array fromArrayType = (Type.Array)Type.fromTypeProto(serializationContext,
                    Objects.requireNonNull(arrayCoercionBiFunctionProto.getFromArrayType()));
            final Type.Array toArrayType = (Type.Array)Type.fromTypeProto(serializationContext,
                    Objects.requireNonNull(arrayCoercionBiFunctionProto.getToArrayType()));
            final CoercionTrieNode elementsTrie;
            if (arrayCoercionBiFunctionProto.hasElementsTrie()) {
                elementsTrie = CoercionTrieNode.fromProto(serializationContext, arrayCoercionBiFunctionProto.getElementsTrie());
            } else {
                elementsTrie = null;
            }
            return new ArrayCoercionBiFunction(fromArrayType, toArrayType, elementsTrie);
        }

        /**
         * Deserializer.
         */
        @AutoService(PlanDeserializer.class)
        public static class Deserializer implements PlanDeserializer<PArrayCoercionBiFunction, ArrayCoercionBiFunction> {
            @Nonnull
            @Override
            public Class<PArrayCoercionBiFunction> getProtoMessageClass() {
                return PArrayCoercionBiFunction.class;
            }

            @Nonnull
            @Override
            public ArrayCoercionBiFunction fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                                     @Nonnull final PArrayCoercionBiFunction arrayCoercionBiFunctionProto) {
                return ArrayCoercionBiFunction.fromProto(serializationContext, arrayCoercionBiFunctionProto);
            }
        }
    }

    /**
     * Deserializer.
     */
    @AutoService(PlanDeserializer.class)
    public static class Deserializer implements PlanDeserializer<PPromoteValue, PromoteValue> {
        @Nonnull
        @Override
        public Class<PPromoteValue> getProtoMessageClass() {
            return PPromoteValue.class;
        }

        @Nonnull
        @Override
        public PromoteValue fromProto(@Nonnull final PlanSerializationContext serializationContext,
                                      @Nonnull final PPromoteValue promoteValueProto) {
            return PromoteValue.fromProto(serializationContext, promoteValueProto);
        }
    }
}
