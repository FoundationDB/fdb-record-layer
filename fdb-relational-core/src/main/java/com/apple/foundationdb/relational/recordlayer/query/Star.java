/*
 * Star.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2025 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.recordlayer.query;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.ConstantObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.RecordConstructorValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.cascades.values.Values;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * This represents a SQL {@code *} expression, it is capable of understanding the expanded representation of the star
 * (in terms of other {@link Expression}(s).
 */
@SuppressWarnings("OptionalUsedAsFieldOrParameterType")
@API(API.Status.EXPERIMENTAL)
public final class Star extends Expression {

    @Nonnull
    private final List<Expression> expansion;

    private Star(@Nonnull Optional<Identifier> qualifier, @Nonnull DataType dataType, @Nonnull Value expression,
                 @Nonnull Iterable<Expression> expansion) {
        super(qualifier, dataType, expression);
        Assert.thatUnchecked(expression.getResultType().isRecord());
        Assert.thatUnchecked(dataType.getCode() == DataType.Code.STRUCT);
        Assert.thatUnchecked(Iterables.size(expansion) == ((DataType.StructType) dataType).getFields().size());
        this.expansion = ImmutableList.copyOf(expansion);
    }

    @Nonnull
    @Override
    protected Expression createNew(@Nonnull Optional<Identifier> newName, @Nonnull DataType newDataType, @Nonnull Value newUnderlying, @Nonnull Visibility newVisibility) {
        throw new RelationalException("attempt to recreate new star expression", ErrorCode.INTERNAL_ERROR).toUncheckedWrappedException();
    }

    @Nonnull
    public List<Expression> getExpansion() {
        return expansion;
    }

    @Nonnull
    @Override
    public Expression withQualifier(@Nonnull Collection<String> qualifier) {
        if (getName().isEmpty()) {
            return this;
        }
        final var name = getName().get();
        final var newNameMaybe = name.withQualifier(qualifier);
        final var newExpansionMaybe = expansion.stream().map(expression -> expression.withQualifier(qualifier)).collect(ImmutableList.toImmutableList());
        if (!newNameMaybe.equals(name) || !Objects.equals(newExpansionMaybe, expansion)) {
            return new Star(Optional.of(newNameMaybe), getDataType(), getUnderlying(), newExpansionMaybe);
        }
        return this;
    }

    @Nonnull
    @Override
    public Expression withName(@Nonnull Identifier name) {
        Assert.failUnchecked("attempt to name a star expression");
        return null;
    }

    @Nonnull
    @Override
    public Expression withUnderlying(@Nonnull Value underlying) {
        Assert.failUnchecked("attempt to replace underlying value of a star expression");
        return null;
    }

    /**
     * Replaces all the {@link ConstantObjectValue} objects with corresponding {@link LiteralValue}s of the star expansion.
     *
     * @param literals The array of literals.
     * @return a new {@link Expressions} list where each {@link Expression} internal {@link Value} with {@link LiteralValue}s
     * instead of any {@link ConstantObjectValue}s.
     */
    @Nonnull
    @Override
    public Expressions dereferenced(@Nonnull Literals literals) {
        return Expressions.of(expansion).dereferenced(literals);
    }

    @Nonnull
    @Override
    public EphemeralExpression asEphemeral() {
        throw new RelationalException("attempt to create an ephemeral expression from a star", ErrorCode.INTERNAL_ERROR).toUncheckedWrappedException();
    }

    @Override
    public String toString() {
        return "* ≍" + (expansion.stream()
                .flatMap(exp -> exp.getName().stream()))
                .map(Identifier::toString)
                .collect(Collectors.joining(",")) + "|" + getDataType() + "| ⇾ " + getUnderlying();
    }

    @Nonnull
    public static Star overQuantifier(@Nonnull Optional<Identifier> qualifier,
                                      @Nonnull Value quantifier,
                                      @Nonnull String typeName,
                                      @Nonnull Expressions expansion) {
        final var starType = createStarType(typeName, expansion);
        final Value underlying = resolveUnderlyingValue(quantifier, expansion);
        return new Star(qualifier, starType, underlying, expansion);
    }

    @Nonnull
    public static Star overQuantifiers(@Nonnull Optional<Identifier> qualifier,
                                       @Nonnull List<QuantifiedObjectValue> quantifiers,
                                       @Nonnull String typeName,
                                       @Nonnull Expressions expansion) {
        final var underlyingStarType = quantifiers.size() == 1 ? quantifiers.get(0) : RecordConstructorValue.ofUnnamed(quantifiers);
        final var starType = createStarType(typeName, expansion);
        final Value underlying = resolveUnderlyingValue(underlyingStarType, expansion);
        return new Star(qualifier, starType, underlying, expansion);
    }

    @Nonnull
    public static Star overIndividualExpressions(@Nonnull Optional<Identifier> qualifier,
                                                 @Nonnull String typeName,
                                                 @Nonnull Expressions expansion) {
        final DataType.StructType starType = createStarType(typeName, expansion);
        final Value underlying = resolveUnderlyingValue(null, expansion);
        return new Star(qualifier, starType, underlying, expansion);
    }

    /**
     * Determines the value that a star over the given expansion flows. Where possible, this is an existing value
     * rather than a new record constructor over the expansion.
     *
     * @param existingValue a value that the star should flow as is if it has the appropriate type (of a record
     *        constructor over the expansion), or {@code null} if no such value is at hand
     * @param expansion the expansion of the star
     * @return the value that the star flows
     */
    @Nonnull
    private static Value resolveUnderlyingValue(@Nullable Value existingValue, @Nonnull Expressions expansion) {
        final RecordConstructorValue rcv = RecordConstructorValue.ofColumns(expansion.underlyingAsColumns());
        final Type rcvType = rcv.getResultType();

        // Use the existing value if it has the type of a record constructor over the expansion. This way we avoid an
        // unnecessary record constructor if there already is a value of the correct type. It also allows us to modify
        // the underlying type coming from a quantifier (e.g., to remove pseudo-columns).
        if (existingValue != null && rcvType.equals(existingValue.getResultType())) {
            return existingValue;
        }

        // See if the expansion spells out a record field by field. If there isn’t one, the only thing we can flow is
        // the RCV over the expansion.
        final Value commonRecord = Values.findCommonRecord(rcv);
        if (commonRecord == null) {
            return rcv;
        }

        // Use the common record if it has the correct type. Using the record preserves the name of its record type.
        // An example here is the element of an explode, whose quantifier flows the element together with its ordinal.
        final Type commonRecordType = commonRecord.getResultType();
        if (rcvType.equals(commonRecordType)) {
            return commonRecord;
        }

        // Name the record constructor after the common record if that is a nullable record that differs from the record
        // constructor only in nullability. For example, this could be the null-supplying side of an outer join.
        // A nullable record is not the same as a record constructor over its fields, as the latter is never NULL,
        // so the record constructor cannot replace it. But we can at least preserve the name of the record type.
        if (commonRecordType instanceof Type.Record recordType
                && recordType.isNullable()
                && recordType.getName() != null
                && rcvType.equals(recordType.withNullability(false))) {
            return RecordConstructorValue.ofColumnsAndName(expansion.underlyingAsColumns(), recordType.getName());
        }

        return rcv;
    }

    @Nonnull
    private static DataType.StructType createStarType(@Nonnull String name,
                                                      @Nonnull Expressions expansion) {
        final ImmutableList.Builder<DataType.StructType.Field> fields = ImmutableList.builder();
        int i = 0;
        for (final var expression : expansion) {
            fields.add(DataType.StructType.Field.from(expression.getName().map(Identifier::toString)
                    .orElseGet(() -> expression.getUnderlying().toString()), expression.getDataType(), i));
            i++;
        }
        return DataType.StructType.from(name, fields.build(), true);
    }
}
