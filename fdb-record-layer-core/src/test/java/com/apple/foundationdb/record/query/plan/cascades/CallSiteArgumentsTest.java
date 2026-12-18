/*
 * CallSiteArgumentsTest.java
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

package com.apple.foundationdb.record.query.plan.cascades;

import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.QuantifiedObjectValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.Set;

/**
 * Tests for {@link CallSiteArguments}, its two calling conventions, and the components a call site carries alongside
 * its arguments: the {@link CallSiteArguments.WindowSpecification}, the in-call {@code ORDER BY}, and the
 * {@link CallSiteOrderingPart}s that both {@code ORDER BY}s consist of.
 */
class CallSiteArgumentsTest {

    @Nonnull
    private static final Value ONE = LiteralValue.ofScalar(1);
    @Nonnull
    private static final Value TWO = LiteralValue.ofScalar(2);
    @Nonnull
    private static final CallSiteArguments.Option<Integer> AN_OPTION = CallSiteArguments.Option.ofInteger("anInt");

    @Test
    void emptyCallSiteCarriesNothing() {
        final var empty = CallSiteArguments.empty();

        Assertions.assertSame(CallSiteArguments.EMPTY, empty, "empty() should hand out the shared instance");
        Assertions.assertTrue(empty.isEmpty());
        Assertions.assertEquals(0, empty.arity());
        Assertions.assertEquals(0, empty.size());
        Assertions.assertFalse(empty.isNamed(), "an empty call site uses the positional convention");
        Assertions.assertFalse(empty.isWindowed());
        Assertions.assertFalse(empty.hasOrderingParts());
        Assertions.assertTrue(empty.getOrderingParts().isEmpty());
        Assertions.assertFalse(empty.hasOptions());
        Assertions.assertTrue(empty.isSimple(), "a call site without options or a window specification is simple");
    }

    @Test
    void positionalFactoriesAgree() {
        final var expected = CallSiteArguments.ofPositional(ImmutableList.of(ONE, TWO));

        Assertions.assertEquals(expected, CallSiteArguments.ofPositional(ONE, TWO),
                "the varargs factory should agree with the list factory");
        Assertions.assertEquals(expected,
                CallSiteArguments.ofPositional(Iterables.concat(ImmutableList.of(ONE), ImmutableList.of(TWO))),
                "the iterable factory should agree with the list factory");
        Assertions.assertEquals(expected.hashCode(), CallSiteArguments.ofPositional(ONE, TWO).hashCode());

        Assertions.assertEquals(ImmutableList.of(ONE, TWO), expected.getArgumentsList());
        Assertions.assertEquals(2, expected.arity());
        Assertions.assertEquals(expected.arity(), expected.size(), "arity() and size() count the same arguments");
        Assertions.assertFalse(expected.isEmpty());
    }

    @Test
    void singleArgumentPositionalFactoryAgreesWithListFactory() {
        Assertions.assertEquals(CallSiteArguments.ofPositional(ImmutableList.of(ONE)),
                CallSiteArguments.ofPositional(ONE));
        Assertions.assertEquals(1, CallSiteArguments.ofPositional(ONE).arity());
    }

    @Test
    void namedFactoriesAgree() {
        final var singleNamed = CallSiteArguments.ofNamed("a", ONE);

        Assertions.assertEquals(CallSiteArguments.ofNamed(ImmutableMap.of("a", ONE)), singleNamed,
                "the single-argument factory should agree with the map factory");
        Assertions.assertTrue(singleNamed.isNamed());
        Assertions.assertEquals(ImmutableMap.of("a", ONE), singleNamed.asNamedArguments().namedArguments());
        Assertions.assertEquals(1, singleNamed.arity());
    }

    @Test
    void namedArgumentsAreKeptInSuppliedOrder() {
        // the arguments come back in the map's iteration order, not sorted by name
        final var arguments = CallSiteArguments.ofNamed(ImmutableMap.of("b", TWO, "a", ONE));

        Assertions.assertEquals(ImmutableList.of(TWO, ONE), arguments.getArgumentsList());
        Assertions.assertEquals(ImmutableList.of(TWO, ONE), ImmutableList.copyOf(arguments.getArguments()));
        Assertions.assertEquals(2, arguments.arity());
    }

    @Test
    void positionalCallSiteIsSimpleOnlyWithoutOptionsAndWindow() {
        final var plain = CallSiteArguments.ofPositional(ONE);

        Assertions.assertTrue(plain.isSimple());
        Assertions.assertTrue(plain.isSimplePositional());
        Assertions.assertFalse(plain.isSimpleNamed(), "a positional call site is never simply named");

        final var withOption = plain.withOption(AN_OPTION, 7);
        Assertions.assertFalse(withOption.isSimple(), "options make a call site non-simple");
        Assertions.assertFalse(withOption.isSimplePositional());
        Assertions.assertTrue(withOption.hasOptions());

        final var windowed = plain.withWindowSpecification(windowSpecification());
        Assertions.assertFalse(windowed.isSimple(), "a window specification makes a call site non-simple");
        Assertions.assertTrue(windowed.isWindowed());
    }

    @Test
    void namedCallSiteIsSimpleOnlyWithoutOptionsAndWindow() {
        final var plain = CallSiteArguments.ofNamed("a", ONE);

        Assertions.assertTrue(plain.isSimple());
        Assertions.assertTrue(plain.isSimpleNamed());
        Assertions.assertFalse(plain.isSimplePositional(), "a named call site is never simply positional");

        Assertions.assertFalse(plain.withOption(AN_OPTION, 7).isSimpleNamed(),
                "options make a named call site non-simple");
        Assertions.assertFalse(plain.withWindowSpecification(windowSpecification()).isSimpleNamed(),
                "a window specification makes a named call site non-simple");
    }

    @Test
    void withArgumentsKeepsOptionsAndWindowSpecification() {
        final var arguments = CallSiteArguments.ofPositional(ONE)
                .withOption(AN_OPTION, 7)
                .withWindowSpecification(windowSpecification());

        final var withNewArguments = arguments.withArguments(ImmutableList.of(TWO));

        Assertions.assertEquals(ImmutableList.of(TWO), withNewArguments.getArgumentsList());
        assertOptionAndWindowRetained(withNewArguments);
        Assertions.assertEquals(ImmutableList.of(ONE), arguments.getArgumentsList(),
                "the original call site should be unchanged");
    }

    @Test
    void withNamedArgumentsSwitchesPositionalCallSiteToNamedConvention() {
        final var arguments = CallSiteArguments.ofPositional(ONE)
                .withOption(AN_OPTION, 7)
                .withWindowSpecification(windowSpecification());

        final var named = arguments.withNamedArguments(ImmutableMap.of("a", TWO));

        Assertions.assertTrue(named.isNamed(), "the call site should now use the named convention");
        Assertions.assertEquals(ImmutableMap.of("a", TWO), named.asNamedArguments().namedArguments());
        assertOptionAndWindowRetained(named);
        Assertions.assertFalse(arguments.isNamed(), "the original call site should still be positional");
    }

    @Test
    void withNamedArgumentsReplacesTheArgumentsOfANamedCallSite() {
        final var arguments = CallSiteArguments.ofNamed("a", ONE)
                .withOption(AN_OPTION, 7)
                .withWindowSpecification(windowSpecification());

        final var replaced = arguments.withNamedArguments(ImmutableMap.of("b", TWO));

        Assertions.assertTrue(replaced.isNamed());
        Assertions.assertEquals(ImmutableMap.of("b", TWO), replaced.asNamedArguments().namedArguments());
        assertOptionAndWindowRetained(replaced);
    }

    @Test
    void withArgumentsSwitchesNamedCallSiteToPositionalConvention() {
        final var arguments = CallSiteArguments.ofNamed("a", ONE)
                .withOption(AN_OPTION, 7)
                .withWindowSpecification(windowSpecification());

        final var positional = arguments.withArguments(ImmutableList.of(TWO));

        Assertions.assertFalse(positional.isNamed(), "the call site should now use the positional convention");
        Assertions.assertEquals(ImmutableList.of(TWO), positional.getArgumentsList());
        assertOptionAndWindowRetained(positional);
    }

    @Test
    void withOptionsKeepsConventionArgumentsAndWindowSpecification() {
        final var options = CallSiteArguments.Options.builder().put(AN_OPTION, 7).build();

        final var positional = CallSiteArguments.ofPositional(ONE)
                .withWindowSpecification(windowSpecification())
                .withOptions(options);
        Assertions.assertFalse(positional.isNamed());
        Assertions.assertEquals(ImmutableList.of(ONE), positional.getArgumentsList());
        assertOptionAndWindowRetained(positional);

        final var named = CallSiteArguments.ofNamed("a", ONE)
                .withWindowSpecification(windowSpecification())
                .withOptions(options);
        Assertions.assertTrue(named.isNamed());
        Assertions.assertEquals(ImmutableMap.of("a", ONE), named.asNamedArguments().namedArguments());
        assertOptionAndWindowRetained(named);
    }

    @Test
    void withOptionsCanClearTheOptionsOfACallSite() {
        final var arguments = CallSiteArguments.ofPositional(ONE).withOption(AN_OPTION, 7);

        final var withoutOptions = arguments.withOptions(CallSiteArguments.Options.empty());

        Assertions.assertFalse(withoutOptions.hasOptions());
        Assertions.assertTrue(withoutOptions.getOption(AN_OPTION).isEmpty());
        Assertions.assertTrue(withoutOptions.isSimplePositional());
        Assertions.assertTrue(arguments.hasOptions(), "the original call site should be unchanged");
    }

    @Test
    void withWindowSpecificationKeepsConventionArgumentsAndOptions() {
        final var specification = windowSpecification();

        final var positional = CallSiteArguments.ofPositional(ONE)
                .withOption(AN_OPTION, 7)
                .withWindowSpecification(specification);
        Assertions.assertFalse(positional.isNamed());
        Assertions.assertEquals(ImmutableList.of(ONE), positional.getArgumentsList());
        assertOptionAndWindowRetained(positional);

        final var named = CallSiteArguments.ofNamed("a", ONE)
                .withOption(AN_OPTION, 7)
                .withWindowSpecification(specification);
        Assertions.assertTrue(named.isNamed());
        Assertions.assertEquals(ImmutableMap.of("a", ONE), named.asNamedArguments().namedArguments());
        assertOptionAndWindowRetained(named);
    }

    @Test
    void withWindowSpecificationCanUnwindACallSite() {
        final var arguments = CallSiteArguments.ofPositional(ONE).withWindowSpecification(windowSpecification());

        final var unwound = arguments.withWindowSpecification(CallSiteArguments.WindowSpecification.NONE);

        Assertions.assertFalse(unwound.isWindowed());
        Assertions.assertTrue(unwound.isSimplePositional());
        Assertions.assertTrue(arguments.isWindowed(), "the original call site should be unchanged");
    }

    @Test
    void windowSpecificationIsNoneOnlyWhenBothComponentsAreEmpty() {
        Assertions.assertTrue(CallSiteArguments.WindowSpecification.NONE.isNone());
        Assertions.assertTrue(new CallSiteArguments.WindowSpecification(ImmutableList.of(), ImmutableList.of()).isNone(),
                "an independently built empty specification should also count as none");
        Assertions.assertFalse(
                new CallSiteArguments.WindowSpecification(ImmutableList.of(ONE), ImmutableList.of()).isNone(),
                "a PARTITION BY only specification is a window specification");
        Assertions.assertFalse(new CallSiteArguments.WindowSpecification(ImmutableList.of(),
                        ImmutableList.of(orderingPart(OrderingPart.RequestedSortOrder.ASCENDING))).isNone(),
                "an ORDER BY only specification is a window specification");
    }

    @Test
    void functionThatDeclaresNoOptionsRejectsEveryOption() {
        // a function that does not override getSupportedOptions() understands no option at all
        final var function = new BuiltInFunction<Value>("aFunction", ImmutableList.of(),
                (builtInFunction, arguments) -> ONE) {
        };
        Assertions.assertTrue(function.getSupportedOptions().isEmpty(),
                "the default should be to declare no options");

        final var callSite = CallSiteArguments.ofPositional(ONE).withOption(AN_OPTION, 7);
        final var semanticException = Assertions.assertThrows(SemanticException.class,
                () -> function.encapsulate(callSite),
                "an option should be rejected rather than silently dropped");

        Assertions.assertEquals(SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES,
                semanticException.getErrorCode());
        Assertions.assertEquals(AN_OPTION.getName(),
                semanticException.getLogInfo().get(LogMessageKeys.OPTION_NAME.toString()));
        Assertions.assertEquals("aFunction",
                semanticException.getLogInfo().get(LogMessageKeys.FUNCTION.toString()));
    }

    @Test
    void functionThatDeclaresNoOptionsAcceptsACallSiteWithoutOptions() {
        final var function = new BuiltInFunction<Value>("aFunction", ImmutableList.of(),
                (builtInFunction, arguments) -> ONE) {
        };

        Assertions.assertEquals(ONE, function.encapsulate(CallSiteArguments.ofPositional(ONE)),
                "a call site without options should not be affected by the option validation");
    }

    @Test
    void orderingPartsMakeACallSiteNonSimpleAndNonEmpty() {
        final var positional = CallSiteArguments.ofPositional(ONE).withOrderingParts(orderingParts());
        Assertions.assertTrue(positional.hasOrderingParts());
        Assertions.assertFalse(positional.isSimple(), "an in-call ORDER BY makes a call site non-simple");
        Assertions.assertFalse(positional.isSimplePositional());
        Assertions.assertFalse(positional.isWindowed(), "an in-call ORDER BY is not a window");

        final var named = CallSiteArguments.ofNamed("a", ONE).withOrderingParts(orderingParts());
        Assertions.assertFalse(named.isSimpleNamed(), "an in-call ORDER BY makes a named call site non-simple");

        final var noArguments = CallSiteArguments.empty().withOrderingParts(orderingParts());
        Assertions.assertFalse(noArguments.isEmpty(), "a call site with an in-call ORDER BY is not empty");
    }

    @Test
    void withOrderingPartsKeepsConventionArgumentsOptionsAndWindowSpecification() {
        final var positional = CallSiteArguments.ofPositional(ONE)
                .withOption(AN_OPTION, 7)
                .withWindowSpecification(windowSpecification())
                .withOrderingParts(orderingParts());
        Assertions.assertFalse(positional.isNamed());
        Assertions.assertEquals(ImmutableList.of(ONE), positional.getArgumentsList());
        assertOptionAndWindowRetained(positional);
        Assertions.assertEquals(orderingParts(), positional.getOrderingParts());

        final var named = CallSiteArguments.ofNamed("a", ONE)
                .withOption(AN_OPTION, 7)
                .withWindowSpecification(windowSpecification())
                .withOrderingParts(orderingParts());
        Assertions.assertTrue(named.isNamed());
        Assertions.assertEquals(ImmutableMap.of("a", ONE), named.asNamedArguments().namedArguments());
        assertOptionAndWindowRetained(named);
        Assertions.assertEquals(orderingParts(), named.getOrderingParts());
    }

    @Test
    void everyDerivationKeepsTheOrderingParts() {
        final var positional = CallSiteArguments.ofPositional(ONE).withOrderingParts(orderingParts());
        final var named = CallSiteArguments.ofNamed("a", ONE).withOrderingParts(orderingParts());
        final var options = CallSiteArguments.Options.builder().put(AN_OPTION, 7).build();

        for (final var arguments : ImmutableList.of(positional, named)) {
            Assertions.assertEquals(orderingParts(),
                    arguments.withArguments(ImmutableList.of(TWO)).getOrderingParts());
            Assertions.assertEquals(orderingParts(),
                    arguments.withNamedArguments(ImmutableMap.of("b", TWO)).getOrderingParts());
            Assertions.assertEquals(orderingParts(), arguments.withOptions(options).getOrderingParts());
            Assertions.assertEquals(orderingParts(),
                    arguments.withWindowSpecification(windowSpecification()).getOrderingParts());
        }
    }

    @Test
    void withOrderingPartsCanClearTheOrderingOfACallSite() {
        final var arguments = CallSiteArguments.ofPositional(ONE).withOrderingParts(orderingParts());

        final var unordered = arguments.withOrderingParts(ImmutableList.of());

        Assertions.assertFalse(unordered.hasOrderingParts());
        Assertions.assertTrue(unordered.isSimplePositional());
        Assertions.assertEquals(CallSiteArguments.ofPositional(ONE), unordered);
        Assertions.assertTrue(arguments.hasOrderingParts(), "the original call site should be unchanged");

        final var windowed = arguments.withWindowSpecification(windowSpecification());
        Assertions.assertEquals(windowSpecification(),
                windowed.withOrderingParts(ImmutableList.of()).getWindowSpecification(),
                "clearing the call's ORDER BY should leave the window's alone");
    }

    @Test
    void functionThatDoesNotSupportOrderingRejectsAnOrderedCallSite() {
        // a function that does not override supportsOrderingParts() takes no in-call ORDER BY
        final var function = new BuiltInFunction<Value>("aFunction", ImmutableList.of(),
                (builtInFunction, arguments) -> ONE) {
        };
        Assertions.assertFalse(function.supportsOrderingParts(), "the default should be to take no ORDER BY");

        final var callSite = CallSiteArguments.ofPositional(ONE).withOrderingParts(orderingParts());
        final var semanticException = Assertions.assertThrows(SemanticException.class,
                () -> function.encapsulate(callSite),
                "an in-call ORDER BY should be rejected rather than silently dropped");

        Assertions.assertEquals(SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES,
                semanticException.getErrorCode());
        Assertions.assertEquals("aFunction",
                semanticException.getLogInfo().get(LogMessageKeys.FUNCTION.toString()));
    }

    @Test
    void functionThatSupportsOrderingReceivesTheOrderingParts() {
        final var function = new BuiltInFunction<Value>("aFunction", ImmutableList.of(),
                (builtInFunction, arguments) -> arguments.getOrderingParts().get(0).getValue()) {
            @Override
            public boolean supportsOrderingParts() {
                return true;
            }
        };

        final var callSite = CallSiteArguments.ofPositional(ONE)
                .withOrderingParts(ImmutableList.of(
                        new CallSiteOrderingPart(TWO, OrderingPart.RequestedSortOrder.ASCENDING)));
        Assertions.assertEquals(TWO, function.encapsulate(callSite),
                "the function should see the ordering parts of its call site");
    }

    @Test
    void functionThatDoesNotSupportAWindowRejectsAWindowedCallSite() {
        // a function that does not override supportsWindowSpecification() takes no window specification
        final var function = new BuiltInFunction<Value>("aFunction", ImmutableList.of(),
                (builtInFunction, arguments) -> ONE) {
        };
        Assertions.assertFalse(function.supportsWindowSpecification(), "the default should be to take no window");

        final var callSite = CallSiteArguments.ofPositional(ONE).withWindowSpecification(windowSpecification());
        final var semanticException = Assertions.assertThrows(SemanticException.class,
                () -> function.encapsulate(callSite),
                "a window specification should be rejected rather than silently dropped");

        Assertions.assertEquals(SemanticException.ErrorCode.FUNCTION_UNDEFINED_FOR_GIVEN_ARGUMENT_TYPES,
                semanticException.getErrorCode());
        Assertions.assertEquals("aFunction",
                semanticException.getLogInfo().get(LogMessageKeys.FUNCTION.toString()));
    }

    @Test
    void functionThatSupportsAWindowReceivesTheWindowSpecification() {
        final var function = new BuiltInFunction<Value>("aFunction", ImmutableList.of(),
                (builtInFunction, arguments) -> arguments.getWindowSpecification().partitioningValues().get(0)) {
            @Override
            public boolean supportsWindowSpecification() {
                return true;
            }
        };

        final var callSite = CallSiteArguments.ofPositional(TWO).withWindowSpecification(windowSpecification());
        Assertions.assertEquals(ONE, function.encapsulate(callSite),
                "the function should see the window specification of its call site");
    }

    /**
     * Tests for {@link CallSiteOrderingPart}, an {@code ORDER BY} column of a window specification or of a call site.
     */
    @Nested
    class CallSiteOrderingPartTest {

        @Test
        void equalPartsHaveEqualHashCodes() {
            final var part = orderingPart(OrderingPart.RequestedSortOrder.ASCENDING);
            final var samePart = orderingPart(OrderingPart.RequestedSortOrder.ASCENDING);

            Assertions.assertEquals(part, samePart);
            Assertions.assertEquals(part.hashCode(), samePart.hashCode());
            Assertions.assertEquals(part.computeHashCode(), part.hashCode(),
                    "the memoized hash code should be the computed one");
            Assertions.assertEquals(part, part, "a part should be equal to itself");
        }

        @Test
        void partsDifferingInSortOrderAreNotEqual() {
            final var ascending = orderingPart(OrderingPart.RequestedSortOrder.ASCENDING);
            final var descending = orderingPart(OrderingPart.RequestedSortOrder.DESCENDING);

            Assertions.assertNotEquals(ascending, descending);
            Assertions.assertNotEquals(ascending.hashCode(), descending.hashCode());
        }

        @Test
        void partsDifferingInValueAreNotEqual() {
            final var onOne = new CallSiteOrderingPart(ONE, OrderingPart.RequestedSortOrder.ASCENDING);
            final var onTwo = new CallSiteOrderingPart(TWO, OrderingPart.RequestedSortOrder.ASCENDING);

            Assertions.assertNotEquals(onOne, onTwo);
            Assertions.assertNotEquals(onOne.hashCode(), onTwo.hashCode());
        }

        @Test
        void partIsNotEqualToOtherTypes() {
            Assertions.assertNotEquals(orderingPart(OrderingPart.RequestedSortOrder.ASCENDING), ONE);
        }

        @Test
        void getCorrelatedToIsDelegatedToTheOrderingValue() {
            final var alias = CorrelationIdentifier.of("q");
            final var correlatedValue =
                    QuantifiedObjectValue.of(alias, Type.primitiveType(Type.TypeCode.LONG));

            Assertions.assertEquals(Set.of(alias),
                    new CallSiteOrderingPart(correlatedValue, OrderingPart.RequestedSortOrder.ASCENDING)
                            .getCorrelatedTo());
            Assertions.assertTrue(orderingPart(OrderingPart.RequestedSortOrder.ASCENDING).getCorrelatedTo().isEmpty(),
                    "a part ordering by a literal is not correlated to anything");
        }

        @Test
        void directionalSortOrderIsKeptAndNonDirectionalOneFallsBackToTheDefault() {
            final var defaultSortOrder = OrderingPart.RequestedSortOrder.DESCENDING;

            Assertions.assertEquals(OrderingPart.RequestedSortOrder.ASCENDING,
                    orderingPart(OrderingPart.RequestedSortOrder.ASCENDING)
                            .getDirectionalSortOrderOrDefault(defaultSortOrder),
                    "a directional sort order should be kept");
            Assertions.assertEquals(OrderingPart.RequestedSortOrder.ASCENDING_NULLS_LAST,
                    orderingPart(OrderingPart.RequestedSortOrder.ASCENDING_NULLS_LAST)
                            .getDirectionalSortOrderOrDefault(defaultSortOrder),
                    "a directional sort order with counterflowing nulls should be kept as well");
            Assertions.assertEquals(defaultSortOrder,
                    orderingPart(OrderingPart.RequestedSortOrder.ANY)
                            .getDirectionalSortOrderOrDefault(defaultSortOrder),
                    "ANY is not directional, so the default should win");
        }

        @Test
        void toStringRendersTheValueFollowedByTheSortDirection() {
            final var ascending = orderingPart(OrderingPart.RequestedSortOrder.ASCENDING);
            final var descending = orderingPart(OrderingPart.RequestedSortOrder.DESCENDING);

            Assertions.assertEquals(ONE + OrderingPart.RequestedSortOrder.ASCENDING.getArrowIndicator(),
                    ascending.toString());
            Assertions.assertNotEquals(ascending.toString(), descending.toString(),
                    "the rendering should distinguish the sort direction");
            Assertions.assertTrue(ascending.toString().startsWith(ONE.toString()),
                    "the rendering should start with the ordering value");
        }
    }

    @Nonnull
    private static CallSiteOrderingPart orderingPart(@Nonnull final OrderingPart.RequestedSortOrder sortOrder) {
        return new CallSiteOrderingPart(ONE, sortOrder);
    }

    /**
     * An in-call {@code ORDER BY}, different from the one of {@link #windowSpecification()}.
     */
    @Nonnull
    private static ImmutableList<CallSiteOrderingPart> orderingParts() {
        return ImmutableList.of(new CallSiteOrderingPart(TWO, OrderingPart.RequestedSortOrder.ASCENDING_NULLS_LAST));
    }

    @Nonnull
    private static CallSiteArguments.WindowSpecification windowSpecification() {
        return new CallSiteArguments.WindowSpecification(ImmutableList.of(ONE),
                ImmutableList.of(orderingPart(OrderingPart.RequestedSortOrder.DESCENDING)));
    }

    private static void assertOptionAndWindowRetained(@Nonnull final CallSiteArguments arguments) {
        Assertions.assertEquals(7, arguments.getOption(AN_OPTION).orElseThrow(),
                "the option should have survived the derivation");
        Assertions.assertEquals(windowSpecification(), arguments.getWindowSpecification(),
                "the window specification should have survived the derivation");
    }
}
