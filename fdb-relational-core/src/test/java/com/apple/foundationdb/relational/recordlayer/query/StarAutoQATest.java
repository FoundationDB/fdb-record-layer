/*
 * StarAutoQATest.java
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

package com.apple.foundationdb.relational.recordlayer.query;

import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.ConstantObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.RecordConstructorValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class StarAutoQATest {

    private static final Type LONG_TYPE = Type.primitiveType(Type.TypeCode.LONG, false);
    private static final Type NULLABLE_LONG_TYPE = Type.primitiveType(Type.TypeCode.LONG, true);
    private static final Type STRING_TYPE = Type.primitiveType(Type.TypeCode.STRING, true);

    @Test
    void overQuantifierExpansionOfAllFieldsFlowsQuantifierValue() {
        // a star over all fields of a non-nullable record flows the quantifier value itself
        final QuantifiedObjectValue qov = qov(false);
        final Star star = Star.overQuantifier(Optional.of(Identifier.of("T")), qov, "T", expansionOf(qov, 2));

        assertThat(star.getUnderlying()).isSameAs(qov);
        assertThat(star.getExpansion()).hasSize(2);
        assertThat(((DataType.StructType) star.getDataType()).getFields())
                .extracting(DataType.StructType.Field::getName)
                .containsExactly("A", "B");
    }

    @Test
    void overQuantifierExpansionOfFieldSubsetFlowsRecordConstructor() {
        // a star over only a prefix of the fields cannot flow the quantifier value and builds a record constructor
        final QuantifiedObjectValue qov = qov(false);
        final Star star = Star.overQuantifier(Optional.of(Identifier.of("T")), qov, "T", expansionOf(qov, 1));

        final Value underlying = star.getUnderlying();
        assertThat(underlying).isInstanceOf(RecordConstructorValue.class);
        assertThat(((Type.Record) underlying.getResultType()).getFields()).hasSize(1);
        assertThat(underlying.getResultType().isNullable()).isFalse();
    }

    @Test
    void overQuantifierNullableRecordFlowsNonNullableRecordConstructorPreservingName() {
        // a star over a nullable named record flows a non-null record constructor named after the record
        final QuantifiedObjectValue qov = qov(true);
        final Star star = Star.overQuantifier(Optional.of(Identifier.of("T")), qov, "T", expansionOf(qov, 2));

        final Value underlying = star.getUnderlying();
        assertThat(underlying).isInstanceOf(RecordConstructorValue.class);
        final Type.Record recordType = (Type.Record) underlying.getResultType();
        assertThat(recordType.isNullable()).isFalse();
        assertThat(recordType.getName()).isEqualTo("T_RECORD");
        assertThat(recordType.getFields()).hasSize(2);
    }

    @Test
    void dereferencedReplacesConstantsInEveryExpansionItem() {
        // dereferencing a star returns its expansion with each constant object value replaced by its literal
        final var builder = Literals.newBuilder();
        final OrderedLiteral first = builder.addLiteral(LONG_TYPE, 7L, null, null, 1);
        final OrderedLiteral second = builder.addLiteral(LONG_TYPE, 8L, null, null, 2);
        final Literals literals = builder.build();
        final CorrelationIdentifier constantAlias = CorrelationIdentifier.of("constants");
        final Expression c1 = new Expression(Optional.of(Identifier.of("C1")), DataType.LongType.notNullable(),
                ConstantObjectValue.of(constantAlias, first.getConstantId(), LONG_TYPE));
        final Expression c2 = new Expression(Optional.of(Identifier.of("C2")), DataType.LongType.notNullable(),
                ConstantObjectValue.of(constantAlias, second.getConstantId(), LONG_TYPE));
        final Star star = Star.overIndividualExpressions(Optional.of(Identifier.of("T")), "unknown",
                Expressions.of(List.of(c1, c2)));

        final Expressions dereferenced = star.dereferenced(literals);

        assertThat(dereferenced.asList()).hasSize(2);
        assertThat(dereferenced.asList())
                .extracting(expression -> expression.getName().map(Identifier::getName).orElseThrow())
                .containsExactly("C1", "C2");
        assertThat(dereferenced.asList())
                .extracting(Expression::getUnderlying)
                .allSatisfy(value -> assertThat(value).isInstanceOf(LiteralValue.class))
                .extracting(value -> (Object) ((LiteralValue<?>) value).getLiteralValue())
                .containsExactly(7L, 8L);
    }

    @Test
    void withQualifierOnNamedStarQualifiesNameAndExpansion() {
        // qualifying a named star prefixes the star name and re-qualifies its expansion items
        final Expression c1 = new Expression(Optional.of(Identifier.of("C1", List.of("T"))),
                DataType.LongType.notNullable(), LiteralValue.ofScalar(1L));
        final Star star = Star.overIndividualExpressions(Optional.of(Identifier.of("T")), "unknown",
                Expressions.of(List.of(c1)));

        final Expression qualified = star.withQualifier(List.of("DB"));

        assertThat(qualified).isInstanceOf(Star.class);
        assertThat(qualified.getName().orElseThrow().fullyQualifiedName()).containsExactly("DB", "T");
        assertThat(((Star) qualified).getExpansion()).hasSize(1);
        assertThat(((Star) qualified).getExpansion().get(0).getName().orElseThrow().fullyQualifiedName())
                .startsWith("DB");
    }

    @Nonnull
    private static QuantifiedObjectValue qov(boolean nullable) {
        // nullable fields: a field read from a nullable record is always nullable
        final Type.Record recordType = Type.Record.fromFieldsWithName("T_RECORD", nullable, List.of(
                Type.Record.Field.of(NULLABLE_LONG_TYPE, Optional.of("A")),
                Type.Record.Field.of(STRING_TYPE, Optional.of("B"))));
        return QuantifiedObjectValue.of(CorrelationIdentifier.of("q"), recordType);
    }

    @Nonnull
    private static Expressions expansionOf(@Nonnull Value record, int fieldCount) {
        final List<String> names = List.of("A", "B");
        final var builder = ImmutableList.<Expression>builder();
        for (int i = 0; i < fieldCount; i++) {
            builder.add(Expression.of(FieldValue.ofOrdinalNumber(record, i), Identifier.of(names.get(i))));
        }
        return Expressions.of(builder.build());
    }
}
