/*
 * LogicTest.java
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

package com.apple.foundationdb.record.runtime.frlir;

import com.apple.foundationdb.record.EvaluationContext;
import com.apple.foundationdb.record.ir.FrlIrLibrary;
import com.apple.foundationdb.record.ir.cascades.CascadesTypeConverter;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordVersion;
import com.apple.foundationdb.record.query.plan.cascades.BuiltInFunction;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.NotValue;
import com.apple.foundationdb.record.query.plan.cascades.values.RelOpValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.net.URL;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link Logic}, which mirrors the physical operators of {@code RelOpValue}: each variant of the module
 * {@code Logic} gives the result of its physical operator, as a Cascades value with literal operands computes it, for
 * values of each type at the edges of their comparisons: {@code null}, NaN, the two zeros, the infinities, and numbers
 * that lose their value when they become a float or a double.
 */
class LogicTest {
    private static final String LOGIC = "com/apple/foundationdb/record/runtime/frlir/Logic.frlir";
    private static final String NOT_A_UUID = "not a uuid";
    private static final Map<String, Supplier<BuiltInFunction<Value>>> CASCADES_FUNCTIONS =
            ImmutableMap.<String, Supplier<BuiltInFunction<Value>>>builder()
                    .put("equals", RelOpValue.EqualsFn::new)
                    .put("notEquals", RelOpValue.NotEqualsFn::new)
                    .put("lt", RelOpValue.LtFn::new)
                    .put("lte", RelOpValue.LteFn::new)
                    .put("gt", RelOpValue.GtFn::new)
                    .put("gte", RelOpValue.GteFn::new)
                    .put("isDistinctFrom", RelOpValue.IsDistinctFromFn::new)
                    .put("notDistinctFrom", RelOpValue.NotDistinctFromFn::new)
                    .put("isNull", RelOpValue.IsNullFn::new)
                    .put("notNull", RelOpValue.NotNullFn::new)
                    .put("not", NotValue.NotFn::new)
                    .build();

    @Test
    void everyVariantGivesResultOfPhysicalOperatorOfCascades() throws Exception {
        final List<IFunctionDeclarationFragment> variants = variants();
        assertThat(variants).hasSize(334);
        int checks = 0;
        for (final IFunctionDeclarationFragment variant : variants) {
            final CallSite callSite = (CallSite)Logic.class.getMethod(variant.name(), Specialization.class)
                    .invoke(null, new Specialization(new IFunctionReferenceFragment(variant, ImmutableList.of(),
                            variant.type()), TypeRepository.empty()));
            final List<IType> operandTypes = variant.type().parameterTypes();
            for (final List<Object> operands : operandLists(operandTypes)) {
                final Object expected = outcome(() -> cascades(variant.name(), operandTypes, operands));
                // only a string that does not spell a UUID makes the physical operator fail
                if (!operands.contains(NOT_A_UUID)) {
                    assertThat(expected instanceof Class<?>).as("%s<%s>%s fails", variant.name(), operandTypes,
                            operands).isFalse();
                }
                assertThat(outcome(() -> logic(callSite, operands)))
                        .as("%s<%s>%s", variant.name(), operandTypes, operands)
                        .isEqualTo(expected);
                checks++;
            }
        }
        assertThat(checks).isGreaterThan(10_000);
    }

    /**
     * Returns the variants of the overloaded functions of the module {@code Logic}, in the order of the file.
     */
    @Nonnull
    private static List<IFunctionDeclarationFragment> variants() throws Exception {
        final IProgramFragment logic = FrlIrLibrary.load(resourceRoot(LOGIC)).programs().get(Path.of(LOGIC));
        final List<IFunctionDeclarationFragment> variants = new ArrayList<>();
        for (final IStatementFragment statement : Objects.requireNonNull(logic).statements()) {
            if (statement instanceof IModuleBlockFragment module) {
                for (final IStatementFragment member : module.members()) {
                    if (member instanceof IFunctionDeclarationFragment declaration
                            && declaration.variant().isPresent()) {
                        variants.add(declaration);
                    }
                }
            }
        }
        return variants;
    }

    /**
     * Returns every list of operands from the values of the operand types, and the operands of a string compared with
     * a UUID, which are strings that spell UUIDs and one string that does not.
     */
    @Nonnull
    private static List<List<Object>> operandLists(@Nonnull final List<IType> operandTypes) {
        List<List<Object>> lists = ImmutableList.of(ImmutableList.of());
        final boolean withUuid = operandTypes.stream().anyMatch(type -> kind(type) == IPrimitiveType.Kind.UUID);
        for (final IType type : operandTypes) {
            final List<List<Object>> longer = new ArrayList<>();
            for (final List<Object> list : lists) {
                for (final Object value : values(type, withUuid)) {
                    final List<Object> operands = new ArrayList<>(list);
                    operands.add(value);
                    longer.add(operands);
                }
            }
            lists = longer;
        }
        return lists;
    }

    @Nonnull
    private static List<Object> values(@Nonnull final IType type, final boolean withUuid) {
        final List<Object> samples = switch (kind(type)) {
            case BOOLEAN -> ImmutableList.of(true, false);
            case INT -> ImmutableList.of(Integer.MIN_VALUE, -1, 0, 1, 16_777_217, Integer.MAX_VALUE);
            case BIGINT -> ImmutableList.of(Long.MIN_VALUE, -1L, 0L, 1L, 16_777_217L, 9_007_199_254_740_993L,
                    Long.MAX_VALUE);
            case FLOAT -> ImmutableList.of(-0.0f, 0.0f, 1.0f, 16_777_216f, Float.NaN, Float.POSITIVE_INFINITY,
                    Float.NEGATIVE_INFINITY);
            case DOUBLE -> ImmutableList.of(-0.0d, 0.0d, 1.0d, 16_777_217d, 9_007_199_254_740_992d, Double.NaN,
                    Double.NEGATIVE_INFINITY);
            case STRING -> withUuid
                    ? ImmutableList.of(new UUID(0L, 1L).toString(), new UUID(-1L, -1L).toString(), NOT_A_UUID)
                    : ImmutableList.of("", "a", "b", "ab", "B");
            case BYTES -> ImmutableList.of(ByteString.EMPTY, ByteString.copyFrom(new byte[] {0}),
                    ByteString.copyFrom(new byte[] {(byte)0xff}), ByteString.copyFrom(new byte[] {1, 2}));
            case UUID -> ImmutableList.of(new UUID(0L, 0L), new UUID(0L, 1L), new UUID(-1L, -1L), new UUID(1L, 0L));
            case VERSION -> ImmutableList.of(FDBRecordVersion.complete(new byte[10], 0),
                    FDBRecordVersion.complete(new byte[10], 1),
                    FDBRecordVersion.complete(new byte[] {1, 0, 0, 0, 0, 0, 0, 0, 0, 0}, 0));
            default -> throw new IllegalArgumentException("Logic compares only these types");
        };
        final List<Object> values = new ArrayList<>(samples);
        if (type.isNullable()) {
            values.add(null);
        }
        return values;
    }

    @Nullable
    private static Object logic(@Nonnull final CallSite callSite, @Nonnull final List<Object> operands) {
        // the call sites of Logic do not use the execution
        return callSite.evaluate(null, operands).join();
    }

    @Nullable
    private static Object cascades(@Nonnull final String function, @Nonnull final List<IType> operandTypes,
                                   @Nonnull final List<Object> operands) {
        final ImmutableList.Builder<Value> literals = ImmutableList.builder();
        for (int i = 0; i < operands.size(); i++) {
            literals.add(new LiteralValue<>(CascadesTypeConverter.toCascades(operandTypes.get(i)), operands.get(i)));
        }
        final Value value = (Value)Objects.requireNonNull(CASCADES_FUNCTIONS.get(function)).get()
                .encapsulate(CallSiteArguments.ofPositional(literals.build()));
        return value.eval(null, EvaluationContext.empty());
    }

    /**
     * Returns the result of a computation, or the class of the exception that it throws.
     */
    @Nullable
    private static Object outcome(@Nonnull final Supplier<Object> computation) {
        try {
            return computation.get();
        } catch (final RuntimeException e) {
            return e.getClass();
        }
    }

    @Nonnull
    private static IPrimitiveType.Kind kind(@Nonnull final IType type) {
        return ((IPrimitiveType)type).kind();
    }

    @Nonnull
    private static Path resourceRoot(@Nonnull final String resource) throws Exception {
        final URL url = Objects.requireNonNull(LogicTest.class.getClassLoader().getResource(resource));
        Path root = Path.of(url.toURI());
        for (int i = 0; i < Path.of(resource).getNameCount(); i++) {
            root = root.getParent();
        }
        return root;
    }
}
