/*
 * ValueTranslationAutoQATest.java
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

import com.apple.foundationdb.record.query.plan.QueryPlanConstraint;
import com.apple.foundationdb.record.query.plan.cascades.AliasMap;
import com.apple.foundationdb.record.query.plan.cascades.Column;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.ValueEquivalence;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ConstantPredicate;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.translation.MaxMatchMap;
import com.apple.foundationdb.record.query.plan.cascades.values.translation.TranslationMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for value translation and max match maps.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class ValueTranslationAutoQATest {
    @Nonnull
    private final CorrelationIdentifier qtAlias = CorrelationIdentifier.of("T");
    @Nonnull
    private final CorrelationIdentifier ctAlias = CorrelationIdentifier.of("T'");
    @Nonnull
    private final CorrelationIdentifier qmAlias = CorrelationIdentifier.of("M");
    @Nonnull
    private final CorrelationIdentifier cmAlias = CorrelationIdentifier.of("M'");
    @Nonnull
    private final CorrelationIdentifier candidateAlias = CorrelationIdentifier.of("C");

    @Nonnull
    private final QuantifiedObjectValue qt = QuantifiedObjectValue.of(qtAlias, recordTType());
    @Nonnull
    private final QuantifiedObjectValue ct = QuantifiedObjectValue.of(ctAlias, recordTType());
    @Nonnull
    private final QuantifiedObjectValue qm = QuantifiedObjectValue.of(qmAlias, recordMType());
    @Nonnull
    private final QuantifiedObjectValue cm = QuantifiedObjectValue.of(cmAlias, recordMType());

    @Test
    void translateQueryValueMaybeCandidateWithDuplicateColumnsTranslates() {
        // BUG AQA-17: translateQueryValueMaybe calls Iterables.getOnlyElement on Value.pullUp, which can return several
        // results when the candidate repeats a column, so it throws IllegalArgumentException. Spec: MaxMatchMap
        // translateQueryValueMaybe javadoc, returns "the translated query value or Optional.empty()".
        // a query column that the candidate exposes twice can be pulled up through either of them
        final var queryValue = rcv(fv(ct, "a"));
        final var candidateValue = rcv(fv(ct, "a"), fv(ct, "a"));

        final var maxMatchMap = calculate(queryValue, candidateValue);
        assertThat(maxMatchMap.getMap()).isEqualTo(ImmutableMap.of(fv(ct, "a"), fv(ct, "a")));

        final var translated = maxMatchMap.translateQueryValueMaybe(candidateAlias);
        assertThat(translated).isPresent();
        final var c = QuantifiedObjectValue.of(candidateAlias, candidateValue.getResultType());
        assertThat(translated.get()).isIn(rcv(FieldValue.ofOrdinalNumber(c, 0)), rcv(FieldValue.ofOrdinalNumber(c, 1)));
    }

    @Test
    void identityOfTranslateQueryValueMaybeYieldsCandidateReference() {
        // a max match map relating the values as a whole translates the query value to the candidate reference
        final var queryValue = rcv(fv(qt, "a"), qm);
        final var candidateValue = rcv(fv(ct, "a"), cm);
        final var valueEquivalence =
                ValueEquivalence.fromAliasMap(AliasMap.builder().put(qtAlias, ctAlias).put(qmAlias, cmAlias).build());

        final var maxMatchMap = MaxMatchMap.identityOf(queryValue, candidateValue,
                ImmutableSet.of(ctAlias, cmAlias), valueEquivalence);
        final var translated = maxMatchMap.translateQueryValueMaybe(candidateAlias);

        assertThat(translated).contains(QuantifiedObjectValue.of(candidateAlias, candidateValue.getResultType()));
    }

    @Test
    void translateQueryValueMaybeNestedRecordConstructorPullsUpFieldAccesses() {
        // nested field accesses on the query side are pulled up through a nested record constructor on the candidate
        final var queryValue = rcv(fv(ct, "b", "t"), fv(ct, "a", "q"));
        final var innerA = rcv(false, fv(ct, "a", "q"), "q", fv(ct, "a", "r"), "r");
        final var candidateValue = rcv(false, innerA, "x", fv(ct, "b"), "y");

        final var maxMatchMap = calculate(queryValue, candidateValue);
        final var translated = maxMatchMap.translateQueryValueMaybe(candidateAlias);

        assertThat(translated).isPresent();
        final var c = QuantifiedObjectValue.of(candidateAlias, candidateValue.getResultType());
        final var expected = rcv(fv(fv(c, "y"), "t"), fv(fv(c, "x"), "q"));
        assertThat(translated.get().semanticEquals(expected, AliasMap.emptyMap()))
                .as("translated %s, expected %s", translated.get(), expected)
                .isTrue();
        assertThat(translated.get().getCorrelatedTo()).containsExactly(candidateAlias);
    }

    @Test
    void translateCorrelationsTwiceIsIdempotent() {
        // rebasing a value a second time with the same map changes nothing
        final var value = rcv(fv(qt, "a", "q"), rcv(fv(qt, "b"), fv(qm, "m1")), qm);
        final var translationMap = TranslationMap.rebaseWithAliasMap(
                AliasMap.builder().put(qtAlias, ctAlias).put(qmAlias, cmAlias).build());

        final var once = value.translateCorrelations(translationMap, true);
        final var twice = once.translateCorrelations(translationMap, true);

        assertThat(once).isEqualTo(rcv(fv(ct, "a", "q"), rcv(fv(ct, "b"), fv(cm, "m1")), cm));
        assertThat(twice).isEqualTo(once);
    }

    @Test
    void identityOfAgreesWithComputeForSingleRangedOverQuantifier() {
        // identityOf is documented to produce what compute produces for semantically equal values
        final var queryValue = rcv(fv(qt, "a"), fv(qt, "b"));
        final var candidateValue = rcv(fv(ct, "a"), fv(ct, "b"));
        final var rangedOverAliases = ImmutableSet.of(ctAlias);
        final var valueEquivalence = ValueEquivalence.fromAliasMap(AliasMap.ofAliases(qtAlias, ctAlias));

        final var identity = MaxMatchMap.identityOf(queryValue, candidateValue, rangedOverAliases, valueEquivalence);
        final var computed = MaxMatchMap.compute(queryValue, candidateValue, rangedOverAliases, valueEquivalence);

        assertThat(identity.getMap()).isEqualTo(computed.getMap());
        assertThat(identity.translateQueryValueMaybe(candidateAlias))
                .isEqualTo(computed.translateQueryValueMaybe(candidateAlias));
    }

    @Test
    void translateQueryValueMaybeUnmatchedRangedOverLeafIsEmpty() {
        // a query column over a ranged-over alias that the candidate does not expose cannot be translated
        final var queryValue = rcv(fv(ct, "a"), fv(ct, "j"));
        final var candidateValue = rcv(fv(ct, "a"), fv(ct, "b"));

        final var maxMatchMap = calculate(queryValue, candidateValue);

        assertThat(maxMatchMap.translateQueryValueMaybe(candidateAlias)).isEmpty();
    }

    @Test
    void translateQueryValueMaybeKeepsConstantCorrelation() {
        // a query column correlated to an alias that is not ranged over is constant and stays as it is
        final var queryValue = rcv(fv(ct, "a"), fv(cm, "m1"));
        final var candidateValue = rcv(fv(ct, "a"), fv(ct, "b"));

        final var maxMatchMap = MaxMatchMap.compute(queryValue, candidateValue, ImmutableSet.of(ctAlias));
        final var translated = maxMatchMap.translateQueryValueMaybe(candidateAlias);

        assertThat(translated).isPresent();
        final var c = QuantifiedObjectValue.of(candidateAlias, candidateValue.getResultType());
        final var expected = rcv(FieldValue.ofOrdinalNumber(c, 0), fv(cm, "m1"));
        assertThat(translated.get().semanticEquals(expected, AliasMap.emptyMap()))
                .as("translated %s, expected %s", translated.get(), expected)
                .isTrue();
    }

    @Test
    void translateQueryValueMaybeShortCircuitOnQuantifiedCandidate() {
        // a candidate that is just the ranged-over quantifier lets every query field be re-expressed over the candidate
        final var queryValue = rcv(fv(ct, "a", "q"), fv(ct, "b"));

        final var maxMatchMap = calculate(queryValue, ct);
        final var translated = maxMatchMap.translateQueryValueMaybe(candidateAlias);

        assertThat(translated).isPresent();
        final var c = QuantifiedObjectValue.of(candidateAlias, ct.getResultType());
        final var expected = rcv(fv(c, "a", "q"), fv(c, "b"));
        assertThat(translated.get().semanticEquals(expected, AliasMap.emptyMap()))
                .as("translated %s, expected %s", translated.get(), expected)
                .isTrue();
    }

    @Test
    void adjustMaybeTwoLevelsWithReorderedFieldsTranslates() {
        // adjusting a max match map to an upper candidate that reorders the lower candidate's fields keeps the mapping
        final var lowerAlias = CorrelationIdentifier.of("L");
        final var upperAlias = CorrelationIdentifier.of("U");
        final var queryValue = rcv(fv(ct, "b"), fv(ct, "a"));
        final var lowerCandidateValue = rcv(false, fv(ct, "a"), "x", fv(ct, "b"), "y");
        final var lowerRef = QuantifiedObjectValue.of(lowerAlias, lowerCandidateValue.getResultType());
        final var upperCandidateValue = rcv(false, fv(lowerRef, "y"), "p", fv(lowerRef, "x"), "q");

        final var maxMatchMap = calculate(queryValue, lowerCandidateValue);
        final var adjusted = maxMatchMap.adjustMaybe(lowerAlias, upperCandidateValue, ImmutableSet.of(lowerAlias));
        assertThat(adjusted).isPresent();
        final var translated = adjusted.get().translateQueryValueMaybe(upperAlias);

        assertThat(translated).isPresent();
        final var u = QuantifiedObjectValue.of(upperAlias, upperCandidateValue.getResultType());
        final var expected = rcv(fv(u, "p"), fv(u, "q"));
        assertThat(translated.get().semanticEquals(expected, AliasMap.emptyMap()))
                .as("translated %s, expected %s", translated.get(), expected)
                .isTrue();
    }

    @Test
    void pullUpMaybeMapsQueryAliasToTranslatedValue() {
        // the translation map from pullUpMaybe replaces the query alias with the translated query value
        final var queryAlias = CorrelationIdentifier.of("Q");
        final var queryValue = rcv(fv(ct, "b"), fv(ct, "a"));
        final var candidateValue = rcv(false, fv(ct, "a"), "x", fv(ct, "b"), "y");

        final var maxMatchMap = calculate(queryValue, candidateValue);
        final var translationMap = maxMatchMap.pullUpMaybe(queryAlias, candidateAlias);
        assertThat(translationMap).isPresent();

        final var queryRef = QuantifiedObjectValue.of(queryAlias, queryValue.getResultType());
        final var pulledUp = FieldValue.ofOrdinalNumber(queryRef, 1).translateCorrelations(translationMap.get(), true);
        final var c = QuantifiedObjectValue.of(candidateAlias, candidateValue.getResultType());
        // the field access on the substituted record constructor is simplified away
        final var expected = fv(c, "x");
        assertThat(pulledUp.semanticEquals(expected, AliasMap.emptyMap()))
                .as("pulled up %s, expected %s", pulledUp, expected)
                .isTrue();
        assertThat(pulledUp.getCorrelatedTo()).containsExactly(candidateAlias);
    }

    @Test
    void computeWithValueEquivalenceCarriesItsConstraint() {
        // a match that only holds under a constrained value equivalence must keep that constraint in the max match map
        final var queryValue = rcv(fv(ct, "j"), fv(ct, "b"));
        final var candidateValue = rcv(fv(ct, "a"), fv(ct, "b"));
        final var valueEquivalence = ValueEquivalence.valueMapBuilder()
                .add(fv(ct, "j"), fv(ct, "a"), () -> QueryPlanConstraint.ofPredicate(ConstantPredicate.FALSE))
                .build();

        final var maxMatchMap =
                MaxMatchMap.compute(queryValue, candidateValue, ImmutableSet.of(ctAlias), valueEquivalence);

        assertThat(maxMatchMap.translateQueryValueMaybe(candidateAlias)).isPresent();
        assertThat(maxMatchMap.getQueryPlanConstraint().isConstrained())
                .as("constraint of %s", maxMatchMap)
                .isTrue();
    }

    @Test
    void translateQueryValueMaybeArithmeticOverCandidateColumns() {
        // an arithmetic query column over two exposed candidate columns is rebuilt over the candidate reference
        final var queryValue = rcv(new ArithmeticValue(ArithmeticValue.PhysicalOperator.ADD_II,
                fv(ct, "a", "q"), fv(ct, "a", "r")));
        final var candidateValue = rcv(fv(ct, "a", "q"), fv(ct, "a", "r"));

        final var maxMatchMap = calculate(queryValue, candidateValue);
        final var translated = maxMatchMap.translateQueryValueMaybe(candidateAlias);

        assertThat(translated).isPresent();
        final var c = QuantifiedObjectValue.of(candidateAlias, candidateValue.getResultType());
        final var expected = rcv(new ArithmeticValue(ArithmeticValue.PhysicalOperator.ADD_II,
                FieldValue.ofOrdinalNumber(c, 0), FieldValue.ofOrdinalNumber(c, 1)));
        assertThat(translated.get().semanticEquals(expected, AliasMap.emptyMap()))
                .as("translated %s, expected %s", translated.get(), expected)
                .isTrue();
    }

    @Test
    void translateQueryValueMaybeOperandHiddenInCandidateArithmeticIsEmpty() {
        // an operand of a candidate arithmetic value is not reachable, so the query column cannot be translated
        final var queryValue = rcv(fv(ct, "a", "q"));
        final var candidateValue = rcv(new ArithmeticValue(ArithmeticValue.PhysicalOperator.ADD_II,
                fv(ct, "a", "q"), fv(ct, "a", "r")));

        final var maxMatchMap = calculate(queryValue, candidateValue);

        assertThat(maxMatchMap.translateQueryValueMaybe(candidateAlias)).isEmpty();
    }

    @Test
    void translateQueryValueMaybeTwoRangedOverAliasesOneUnmatchedIsEmpty() {
        // with two ranged-over aliases, a query column over the second alias that the candidate lacks blocks translation
        final var queryValue = rcv(fv(ct, "a"), fv(cm, "m1"));
        final var candidateValue = rcv(fv(ct, "a"), fv(cm, "m2"));

        final var maxMatchMap = MaxMatchMap.compute(queryValue, candidateValue, ImmutableSet.of(ctAlias, cmAlias));

        assertThat(maxMatchMap.translateQueryValueMaybe(candidateAlias)).isEmpty();
    }

    @Test
    void translateQueryValueMaybeQueryRepeatingSameColumnTranslatesBoth() {
        // the same query column used twice is translated to the same candidate column at both positions
        final var a = fv(ct, "a");
        final var queryValue = rcv(a, fv(ct, "b"), a);
        final var candidateValue = rcv(fv(ct, "b"), fv(ct, "a"));

        final var maxMatchMap = calculate(queryValue, candidateValue);
        final var translated = maxMatchMap.translateQueryValueMaybe(candidateAlias);

        assertThat(translated).isPresent();
        final var c = QuantifiedObjectValue.of(candidateAlias, candidateValue.getResultType());
        final var expected = rcv(FieldValue.ofOrdinalNumber(c, 1), FieldValue.ofOrdinalNumber(c, 0),
                FieldValue.ofOrdinalNumber(c, 1));
        assertThat(translated.get().semanticEquals(expected, AliasMap.emptyMap()))
                .as("translated %s, expected %s", translated.get(), expected)
                .isTrue();
    }

    @Nonnull
    private static MaxMatchMap calculate(@Nonnull final Value queryValue, @Nonnull final Value candidateValue) {
        return MaxMatchMap.compute(queryValue, candidateValue, candidateValue.getCorrelatedTo());
    }

    @Nonnull
    private static Type.Record recordTType() {
        return record(
                field("a", record(intField("q"), intField("r"))),
                field("b", record(intField("t"), intField("m"))),
                field("j", record(intField("s"), intField("q"))));
    }

    @Nonnull
    private static Type.Record recordMType() {
        return record(intField("m1"), intField("m2"), intField("m3"));
    }

    @Nonnull
    private static Type.Record record(@Nonnull final Type.Record.Field... fields) {
        return Type.Record.fromFields(false, ImmutableList.copyOf(fields));
    }

    @Nonnull
    private static Type.Record.Field intField(@Nonnull final String name) {
        return field(name, Type.primitiveType(Type.TypeCode.INT));
    }

    @Nonnull
    private static Type.Record.Field field(@Nonnull final String name, @Nonnull final Type type) {
        return Type.Record.Field.of(type, Optional.of(name));
    }

    @Nonnull
    private static Value rcv(@Nonnull final Value... values) {
        return RecordConstructorValue.ofUnnamed(Arrays.asList(values));
    }

    @Nonnull
    private static Value rcv(final boolean isNullable, @Nonnull final Object... valuesAndNames) {
        final var columnsBuilder = ImmutableList.<Column<? extends Value>>builder();
        for (int i = 0; i < valuesAndNames.length - 1; i += 2) {
            final var value = (Value)Objects.requireNonNull(valuesAndNames[i]);
            final var fieldName = (String)Objects.requireNonNull(valuesAndNames[i + 1]);
            columnsBuilder.add(Column.of(Optional.of(fieldName), value));
        }
        return RecordConstructorValue.ofColumns(columnsBuilder.build(), isNullable);
    }

    @Nonnull
    private static FieldValue fv(@Nonnull final Value base, @Nonnull final String... names) {
        FieldValue result = FieldValue.ofFieldNameAndFuseIfPossible(base, names[0]);
        for (int i = 1; i < names.length; i++) {
            result = FieldValue.ofFieldNameAndFuseIfPossible(result, names[i]);
        }
        return result;
    }
}
