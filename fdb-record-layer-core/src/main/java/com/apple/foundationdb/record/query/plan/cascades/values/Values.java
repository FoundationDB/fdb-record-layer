/*
 * Values.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2022 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.SemanticException;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.simplification.AbstractValueRuleSet;
import com.apple.foundationdb.record.query.plan.cascades.values.simplification.ValueSimplificationRuleCall;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Streams;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Helper class for dealing with {@link Value}s.
 */
public class Values {
    /**
     * Expand a record value into its field values.
     *
     * @param recordValue the record value
     * @return a list of field values
     */
    @Nonnull
    public static List<Value> deconstructRecord(@Nonnull final Value recordValue) {
        final var resultType = recordValue.getResultType();
        Verify.verify(resultType.isRecord());
        Verify.verify(resultType instanceof Type.Record);
        final Type.Record resultRecordType = (Type.Record)resultType;

        if (recordValue instanceof RecordConstructorValue) {
            final var recordConstructorValue = (RecordConstructorValue)recordValue;
            final List<Value> children = ImmutableList.copyOf(recordConstructorValue.getChildren());
            Verify.verify(Objects.requireNonNull(resultRecordType.getFields()).size() == children.size());
            return children;
        }

        final List<Type.Record.Field> fields = Objects.requireNonNull(resultRecordType.getFields());
        final ImmutableList.Builder<Value> resultBuilder = ImmutableList.builder();
        for (int i = 0; i < fields.size(); i++) {
            resultBuilder.add(FieldValue.ofOrdinalNumberAndFuseIfPossible(recordValue, i));
        }
        return resultBuilder.build();
    }

    @Nonnull
    public static List<Value> simplify(@Nonnull final Iterable<Value> values,
                                       @Nonnull final AbstractValueRuleSet<Value, ValueSimplificationRuleCall> ruleSet,
                                       @Nonnull final EvaluationContext evaluationContext,
                                       @Nonnull final AliasMap aliasMap,
                                       @Nonnull final Set<CorrelationIdentifier> constantAliases) {
        return Streams.stream(values)
                .map(value -> value.simplify(ruleSet, evaluationContext, aliasMap, constantAliases))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Method to construct a set of {@link Value} that can be used to express orderings based on the type of a flowed
     * object.
     *
     * <p>For instance, a {@link QuantifiedObjectValue} of some alias flows records of the shape
     * {@code ((a as a, b as b) as x, c as y)} where {@code a}, {@code b}, and {@code c} are of primitive types. This
     * method uses this type information to construct a list of accessors that retrieve the primitive data elements of
     * that flowed record, i.e, this method would return {@code {_.x.a, _.x,b, _.y}}.
     * <br>
     *
     * @param type the type used to construct accessors for
     * @param baseValueSupplier a supplier that creates a base value the accessors are expressed over
     * @return a list of {@link Value}s consisting of the accessors to primitive elements of the given type.
     */
    @Nonnull
    public static List<Value> primitiveAccessorsForType(@Nonnull final Type type,
                                                        @Nonnull final Supplier<Value> baseValueSupplier) {
        final List<Value> result;
        if (type.getTypeCode() == Type.TypeCode.RECORD) {
            result = deconstructRecordRecursively(baseValueSupplier.get());
        } else {
            result = ImmutableList.of(baseValueSupplier.get());
        }
        SemanticException.check(result.stream().allMatch(
                v -> v.getResultType().isPrimitive() || v.getResultType().isEnum()),
                SemanticException.ErrorCode.ORDERING_IS_OF_INCOMPATIBLE_TYPE);
        return result;
    }

    /**
     * Expand a record value recursively into its field values.
     *
     * @param recordValue the record value
     * @return a list of field values
     */
    public static List<Value> deconstructRecordRecursively(@Nonnull final Value recordValue) {
        Verify.verify(recordValue.getResultType().isRecord());

        final var orderingValuesBuilder = ImmutableList.<Value>builder();
        final var fields = ((Type.Record)recordValue.getResultType()).getFields();
        for (int i = 0; i < fields.size(); i++) {
            final var field = fields.get(i);
            final var singleStepPath =
                    FieldValue.FieldPath.ofSingle(FieldValue.ResolvedAccessor.of(field, i));
            final var childValue = FieldValue.ofFieldsAndFuseIfPossible(recordValue, singleStepPath);
            if (childValue.getResultType().getTypeCode() != Type.TypeCode.RECORD) {
                orderingValuesBuilder.add(childValue);
            } else {
                deconstructRecordRecursively(childValue).forEach(orderingValuesBuilder::add);
            }
        }

        return orderingValuesBuilder.build();
    }

    /**
     * Attempts to collapse a {@link RecordConstructorValue} that redundantly represents a simple field selection back
     * to its underlying record value.
     *
     * <p>This method delegates to {@link #findCommonRecord} to check if {@code rcv} reconstructs the fields of a record
     * in their sequential order without any transformations. In addition, the type of {@code rcv} must match the type
     * of the underlying record, including its nullability. If these properties hold, this method returns the underlying
     * record value.
     *
     * <p>For example, if {@code rcv} takes a record {@code r} of three fields and creates {@code (r.field0, r.field1,
     * r.field2)} where the fields are accessed in order (0, 1, 2), this method returns {@code r}.
     *
     * @param rcv the record constructor to potentially collapse
     * @return an {@link Optional} containing the underlying record value, if any; else {@link Optional#empty()}
     */
    @Nonnull
    public static Optional<Value> collapseSimpleSelectMaybe(@Nonnull final RecordConstructorValue rcv) {
        final Value commonRecord = findCommonRecord(rcv);
        return commonRecord != null && rcv.getResultType().equals(commonRecord.getResultType())
                ? Optional.of(commonRecord)
                : Optional.empty();
    }

    /**
     * Finds the common record that the fields in the given {@link RecordConstructorValue} are read from (if any).
     * The following properties must hold for {@code rcv}:
     * <ul>
     * <li>All children are {@link FieldValue} instances.
     * <li>The fields are accessed in sequential order (0, 1, 2, …).
     * <li>All field values reference the same underlying record.
     * </ul>
     * Note that the record constructor doesn’t necessarily have to read <i>all</i> fields of the common record.
     *
     * <p>For example, {@code (r.field0, r.field1)} yields {@code r}. However, {@code rcv} may have fewer fields than
     * {@code r}, and {@code rcv} and {@code r} may not have the same result type.
     *
     * @param rcv the record constructor to inspect
     * @return the common record that the children of {@code rcv} read their fields from, if any; else {@code null}
     */
    @Nullable
    public static Value findCommonRecord(@Nonnull final RecordConstructorValue rcv) {
        if (!Iterables.all(rcv.getChildren(), child -> child instanceof FieldValue)) {
            return null;
        }

        Value commonRecord = null;
        int i = 0;
        for (final Value child : rcv.getChildren()) {
            final var fieldValue = (FieldValue)child;
            final FieldValue.FieldPath fieldPath = fieldValue.getFieldPath();
            if (fieldPath.getLastFieldAccessor().getOrdinal() != i) {
                return null;
            }

            // Determine the record that this field is read from. That is the child of the field value with all but the
            // last field of its path applied. If the path has just that one field, the record is the child itself.
            final Value childValue;
            if (fieldPath.size() > 1) {
                childValue = FieldValue.ofFields(fieldValue.getChild(), fieldPath.getFieldPrefix());
            } else {
                Verify.verify(fieldPath.size() == 1);
                childValue = fieldValue.getChild();
            }

            if (commonRecord == null) {
                commonRecord = childValue;
            } else if (!commonRecord.equals(childValue)) {
                return null;
            }

            ++i;
        }
        return commonRecord;
    }
}
