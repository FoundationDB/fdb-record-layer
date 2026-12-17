/*
 * INullableFragment.java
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

package com.apple.foundationdb.record.ir.fragments;

import com.apple.foundationdb.annotation.API;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A nullable conversion: an expression whose value is the value of another expression, and whose type is the type of
 * that expression made nullable. The parser makes one for {@code #nullable(x)}. The conversion states the nullable
 * type where no context gives it, as in {@code let x = #nullable(y)}. Where a context gives the nullable type, a value
 * of the type that is not nullable can stand for a value of the nullable type without a conversion, see
 * {@link IType#isSubtypeOf}. The parser also makes a conversion for an argument of a type that is not nullable, where
 * a call that writes its type arguments has a parameter of the nullable version of that type: with {@code x: int}, the
 * call {@code x <<int?, int?> y} passes {@code #nullable(x)}.
 *
 * <p>A runtime that represents a nullable value as the value itself passes the value on. A lowering that represents a
 * nullable value in another way converts the value here. It also converts the value where a fragment accepts a value
 * of a subtype of the type that the fragment expects.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class INullableFragment implements IExpressionFragment {
    @Nonnull
    private static final String NULLABLE_VALUE = "a nullable conversion needs a value whose type is not nullable";
    @Nonnull
    private static final String NON_NULLABLE_TYPE = "a nullable conversion needs a value of a type that can be "
            + "nullable, which void, a stream type, and a meta type cannot be";

    @Nonnull
    private final IExpressionFragment expression;
    @Nonnull
    private final IType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a nullable conversion.
     *
     * @param expression the expression whose value the conversion gives, of a type that is not nullable and that can
     *        be nullable
     */
    public INullableFragment(@Nonnull final IExpressionFragment expression) {
        this.expression = Objects.requireNonNull(expression);
        final IType expressionType = expression.type();
        Preconditions.checkArgument(!expressionType.isNullable(), NULLABLE_VALUE);
        Preconditions.checkArgument(!expressionType.isVoid() && !(expressionType instanceof IStreamType)
                && !(expressionType instanceof IMetaType), NON_NULLABLE_TYPE);
        this.type = expressionType.withNullability(true);
    }

    /**
     * {@return the expression whose value the conversion gives}
     */
    @Nonnull
    public IExpressionFragment expression() {
        return expression;
    }

    /**
     * Returns the type of the conversion, the type of its expression made nullable.
     *
     * @return the type of the conversion
     */
    @Nonnull
    @Override
    public IType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitNullable(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof INullableFragment that && expression.equals(that.expression);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("nullable conversion", expression);
    }

    @Nonnull
    @Override
    public String toString() {
        return "INullableFragment[expression=" + expression + "]";
    }
}
