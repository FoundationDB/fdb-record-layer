/*
 * Logic.java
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.runtime.CallSite;
import com.apple.foundationdb.record.ir.runtime.Specialization;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordVersion;
import com.apple.foundationdb.record.query.expressions.Comparisons;
import com.apple.foundationdb.record.query.plan.cascades.SemanticException;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BinaryOperator;

/**
 * The Java side of the module {@code Logic} of the runtime library: the logic operators of Cascades. Each function of
 * the module is a built-in function of {@code RelOpValue} or {@code NotValue}, and each variant stands for the physical
 * operator that {@code RelOpValue} chooses for the types of the operands of the variant. The physical operators are
 * private to {@code RelOpValue}, so this class mirrors them, and a change of a physical operator needs the same change
 * here. The initializer of a variant chooses the operator once, from the types of the operands, and each call only
 * applies it:
 * <ul>
 *     <li>Two numbers compare as the operator of Java compares them, which promotes both operands to the wider of
 *     their types: int, bigint, float, and then double. So NaN is equal to nothing, also not to itself.</li>
 *     <li>Two booleans, two strings, and two versions are equal if {@code equals} says so, and {@code compareTo}
 *     orders strings and versions.</li>
 *     <li>Two byte strings and two UUIDs compare as {@link Comparisons#evalComparison} compares them. A string that is
 *     compared with a UUID stands for the UUID that it spells.</li>
 * </ul>
 * A comparison gives {@code null} if an operand is {@code null}, but {@code isDistinctFrom} and
 * {@code notDistinctFrom} take {@code null} for a value, as {@code BinaryPhysicalOperator.eval} does. The comparison
 * types are those of the record layer, see {@link Comparisons.Type}.
 */
@API(API.Status.EXPERIMENTAL)
public final class Logic {
    private Logic() {
    }

    /**
     * Returns the call site of a variant of {@code equals}, the operator {@code ==}, see
     * {@link Comparisons.Type#EQUALS}. The method has the name of the function, as every initializer does.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    @SuppressWarnings("PMD.SuspiciousEqualsMethodName")
    public static CallSite equals(@Nonnull final Specialization specialization) {
        return comparison(specialization, Comparisons.Type.EQUALS);
    }

    /**
     * Returns the call site of a variant of {@code notEquals}, the operator {@code !=}, see
     * {@link Comparisons.Type#NOT_EQUALS}.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite notEquals(@Nonnull final Specialization specialization) {
        return comparison(specialization, Comparisons.Type.NOT_EQUALS);
    }

    /**
     * Returns the call site of a variant of {@code lt}, the operator {@code <}, see
     * {@link Comparisons.Type#LESS_THAN}.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite lt(@Nonnull final Specialization specialization) {
        return comparison(specialization, Comparisons.Type.LESS_THAN);
    }

    /**
     * Returns the call site of a variant of {@code lte}, the operator {@code <=}, see
     * {@link Comparisons.Type#LESS_THAN_OR_EQUALS}.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite lte(@Nonnull final Specialization specialization) {
        return comparison(specialization, Comparisons.Type.LESS_THAN_OR_EQUALS);
    }

    /**
     * Returns the call site of a variant of {@code gt}, the operator {@code >}, see
     * {@link Comparisons.Type#GREATER_THAN}.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite gt(@Nonnull final Specialization specialization) {
        return comparison(specialization, Comparisons.Type.GREATER_THAN);
    }

    /**
     * Returns the call site of a variant of {@code gte}, the operator {@code >=}, see
     * {@link Comparisons.Type#GREATER_THAN_OR_EQUALS}.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite gte(@Nonnull final Specialization specialization) {
        return comparison(specialization, Comparisons.Type.GREATER_THAN_OR_EQUALS);
    }

    /**
     * Returns the call site of a variant of {@code isDistinctFrom}, see {@link Comparisons.Type#IS_DISTINCT_FROM}.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite isDistinctFrom(@Nonnull final Specialization specialization) {
        return comparison(specialization, Comparisons.Type.IS_DISTINCT_FROM);
    }

    /**
     * Returns the call site of a variant of {@code notDistinctFrom}, see {@link Comparisons.Type#NOT_DISTINCT_FROM}.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite notDistinctFrom(@Nonnull final Specialization specialization) {
        return comparison(specialization, Comparisons.Type.NOT_DISTINCT_FROM);
    }

    /**
     * Returns the call site of a variant of {@code isNull}, see {@link Comparisons.Type#IS_NULL}. The operator does the
     * same for all types.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite isNull(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(arguments.get(0) == null);
    }

    /**
     * Returns the call site of a variant of {@code notNull}, see {@link Comparisons.Type#NOT_NULL}. The operator does
     * the same for all types.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite notNull(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> CompletableFuture.completedFuture(arguments.get(0) != null);
    }

    /**
     * Returns the call site of a variant of {@code not}, the operator {@code !} of {@code NotValue}: {@code null} if the
     * operand is {@code null}, and the negation of the operand otherwise.
     *
     * @param specialization the specialization of the variant
     * @return the call site
     */
    @Nonnull
    public static CallSite not(@Nonnull final Specialization specialization) {
        return (execution, arguments) -> {
            final Object operand = arguments.get(0);
            return CompletableFuture.completedFuture(operand == null ? null : !(Boolean)operand);
        };
    }

    /**
     * Returns the call site of a comparison of two operands, with the operator for the types of the operands of the
     * variant.
     */
    @Nonnull
    private static CallSite comparison(@Nonnull final Specialization specialization,
                                       @Nonnull final Comparisons.Type type) {
        final List<IType> operandTypes = specialization.reference().type().parameterTypes();
        final BinaryOperator<Object> operator = operator(type, kind(operandTypes.get(0)), kind(operandTypes.get(1)));
        return (execution, arguments) ->
                CompletableFuture.completedFuture(eval(type, operator, arguments.get(0), arguments.get(1)));
    }

    /**
     * Applies a comparison to two operands that can be {@code null}, as {@code BinaryPhysicalOperator.eval} does.
     */
    @Nullable
    private static Object eval(@Nonnull final Comparisons.Type type, @Nonnull final BinaryOperator<Object> operator,
                               @Nullable final Object left, @Nullable final Object right) {
        if (left == null || right == null) {
            return switch (type) {
                case IS_DISTINCT_FROM -> left != null || right != null;
                case NOT_DISTINCT_FROM -> left == null && right == null;
                default -> null;
            };
        }
        return operator.apply(left, right);
    }

    /**
     * Returns the operator of a comparison for two operands that are not {@code null}, of the kinds of the operand
     * types of a variant.
     */
    @Nonnull
    private static BinaryOperator<Object> operator(@Nonnull final Comparisons.Type type,
                                                   @Nonnull final IPrimitiveType.Kind left,
                                                   @Nonnull final IPrimitiveType.Kind right) {
        final Relation relation = Relation.of(type);
        if (rank(left) >= 0 && rank(right) >= 0) {
            return numbers(relation, rank(left) >= rank(right) ? left : right);
        }
        if (left == IPrimitiveType.Kind.BOOLEAN && right == IPrimitiveType.Kind.BOOLEAN && relation.isEquality()) {
            return objects(relation, null);
        }
        if (left == IPrimitiveType.Kind.STRING && right == IPrimitiveType.Kind.STRING) {
            return objects(relation, (l, r) -> ((String)l).compareTo((String)r));
        }
        if (left == IPrimitiveType.Kind.VERSION && right == IPrimitiveType.Kind.VERSION) {
            return objects(relation, (l, r) -> ((FDBRecordVersion)l).compareTo((FDBRecordVersion)r));
        }
        if (left == right && (left == IPrimitiveType.Kind.BYTES || left == IPrimitiveType.Kind.UUID)) {
            return (l, r) -> Comparisons.evalComparison(type, l, r);
        }
        if (left == IPrimitiveType.Kind.UUID && right == IPrimitiveType.Kind.STRING) {
            return (l, r) -> Comparisons.evalComparison(type, l, uuid((String)r));
        }
        if (left == IPrimitiveType.Kind.STRING && right == IPrimitiveType.Kind.UUID) {
            return (l, r) -> Comparisons.evalComparison(type, uuid((String)l), r);
        }
        throw new IllegalArgumentException("a variant of Logic compares the types of a physical operator of RelOpValue");
    }

    /**
     * Returns the operator of a comparison of two numbers, after the promotion of both to a type.
     */
    @Nonnull
    private static BinaryOperator<Object> numbers(@Nonnull final Relation relation,
                                                  @Nonnull final IPrimitiveType.Kind wider) {
        return switch (wider) {
            case DOUBLE -> (l, r) -> relation.holds(((Number)l).doubleValue(), ((Number)r).doubleValue());
            // a float becomes a double without a change of its value, so two floats compare as their doubles
            case FLOAT -> (l, r) -> relation.holds((double)((Number)l).floatValue(), (double)((Number)r).floatValue());
            default -> (l, r) -> relation.holds(((Number)l).longValue(), ((Number)r).longValue());
        };
    }

    /**
     * Returns the operator of a comparison of two objects: {@code equals} for equality, and the order otherwise.
     */
    @Nonnull
    private static BinaryOperator<Object> objects(@Nonnull final Relation relation,
                                                  @Nullable final Comparator<Object> order) {
        if (relation == Relation.EQUAL) {
            return Object::equals;
        }
        if (relation == Relation.NOT_EQUAL) {
            return (l, r) -> !l.equals(r);
        }
        final Comparator<Object> nonNullOrder = Objects.requireNonNull(order);
        return (l, r) -> relation.holds(nonNullOrder.compare(l, r));
    }

    /**
     * Returns the rank of a numeric kind in the promotion of Java, or -1 for a kind that is not a number.
     */
    private static int rank(@Nonnull final IPrimitiveType.Kind kind) {
        return switch (kind) {
            case INT -> 0;
            case BIGINT -> 1;
            case FLOAT -> 2;
            case DOUBLE -> 3;
            default -> -1;
        };
    }

    @Nonnull
    private static IPrimitiveType.Kind kind(@Nonnull final IType type) {
        if (!(type instanceof IPrimitiveType primitive)) {
            throw new IllegalArgumentException("an operand of a comparison of Logic has a primitive type");
        }
        return primitive.kind();
    }

    /**
     * Returns the UUID that a string spells, as {@code PromoteValue} promotes a string to a UUID.
     */
    @Nonnull
    private static UUID uuid(@Nonnull final String value) {
        try {
            return UUID.fromString(value);
        } catch (final IllegalArgumentException e) {
            throw new SemanticException(SemanticException.ErrorCode.INVALID_UUID_VALUE, value, null);
        }
    }

    /**
     * The relation that a comparison tests, as the operators of Java test it for two numbers, and as the sign of
     * {@code compareTo} tells it for two objects with an order.
     */
    private enum Relation {
        EQUAL,
        NOT_EQUAL,
        LESS,
        LESS_OR_EQUAL,
        GREATER,
        GREATER_OR_EQUAL;

        @Nonnull
        static Relation of(@Nonnull final Comparisons.Type type) {
            return switch (type) {
                case EQUALS, NOT_DISTINCT_FROM -> EQUAL;
                case NOT_EQUALS, IS_DISTINCT_FROM -> NOT_EQUAL;
                case LESS_THAN -> LESS;
                case LESS_THAN_OR_EQUALS -> LESS_OR_EQUAL;
                case GREATER_THAN -> GREATER;
                case GREATER_THAN_OR_EQUALS -> GREATER_OR_EQUAL;
                default -> throw new IllegalArgumentException("a comparison of Logic has a type of RelOpValue");
            };
        }

        boolean isEquality() {
            return this == EQUAL || this == NOT_EQUAL;
        }

        boolean holds(final long left, final long right) {
            return switch (this) {
                case EQUAL -> left == right;
                case NOT_EQUAL -> left != right;
                case LESS -> left < right;
                case LESS_OR_EQUAL -> left <= right;
                case GREATER -> left > right;
                case GREATER_OR_EQUAL -> left >= right;
            };
        }

        boolean holds(final double left, final double right) {
            return switch (this) {
                case EQUAL -> left == right;
                case NOT_EQUAL -> left != right;
                case LESS -> left < right;
                case LESS_OR_EQUAL -> left <= right;
                case GREATER -> left > right;
                case GREATER_OR_EQUAL -> left >= right;
            };
        }

        boolean holds(final int order) {
            return holds(order, 0);
        }
    }
}
