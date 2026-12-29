/*
 * IRecordConcatenationFragment.java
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
import com.google.common.collect.ImmutableList;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A concatenation of records: an expression whose value is a record with the fields of its parts, in order. A part is
 * one field, with its value and its name if it has one, or a record whose fields the concatenation adds, with their
 * names and their numbers. The value of each part is computed once, in the order of the parts, so a part that calls a
 * function calls it once, also if its record has several fields. The type is the record type of all fields, and it is
 * not nullable. The fields must have distinct names and distinct field numbers.
 *
 * <p>The checker makes a concatenation for a record constructor with an expansion with an expression, see
 * {@code recordConstructorField} in the grammar, if the constructor adds the fields of a record: of a record that an
 * expression computes, or of a record that {@code repeat each a} names. Example: in the template instance of
 * {@code #record(repeat each flatten(each x))} for {@code x: record<a: int, b: record<c: int, d: int>>}, the parts are
 * the field {@code a: flatten(x.0)}, whose value is an int, and the record {@code flatten(x.1)}, whose fields
 * {@code c} and {@code d} the concatenation adds. A record constructor whose values are all fields has no part of the
 * second kind, so the checker makes an {@link IRecordConstructorFragment} for it.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IRecordConcatenationFragment implements IExpressionFragment {
    @Nonnull
    private final ImmutableList<Part> parts;
    @Nonnull
    private final IRecordType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a concatenation of records.
     *
     * @param parts the parts in order, any number of them; the fields of all parts must have distinct names and
     *        distinct field numbers
     */
    public IRecordConcatenationFragment(@Nonnull final List<Part> parts) {
        this.parts = ImmutableList.copyOf(parts);
        this.type = new IRecordType(false, this.parts.stream()
                .flatMap(part -> part.fields().stream())
                .collect(ImmutableList.toImmutableList()));
        final List<String> names = type.fields().stream()
                .flatMap(field -> field.name().stream())
                .collect(ImmutableList.toImmutableList());
        Preconditions.checkArgument(names.stream().distinct().count() == names.size(),
                "the fields of a record must have distinct names");
        final List<Integer> numbers = type.fields().stream()
                .flatMap(field -> field.number().stream())
                .collect(ImmutableList.toImmutableList());
        Preconditions.checkArgument(numbers.stream().distinct().count() == numbers.size(),
                "the fields of a record must have distinct field numbers");
    }

    /**
     * {@return the parts in order}
     */
    @Nonnull
    public List<Part> parts() {
        return parts;
    }

    /**
     * Returns the type of the concatenation: the record type of the fields of all parts, in order, not nullable.
     *
     * @return the type of the concatenation
     */
    @Nonnull
    @Override
    public IRecordType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitRecordConcatenation(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IRecordConcatenationFragment that && hashCode() == that.hashCode()
                && parts.equals(that.parts);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("record concatenation", parts);
    }

    @Nonnull
    @Override
    public String toString() {
        return "IRecordConcatenationFragment[parts=" + parts + "]";
    }

    /**
     * A part of a concatenation of records: one field, with its value and its name if it has one, or a record whose
     * fields the concatenation adds.
     */
    public static final class Part implements IFragment {
        @Nonnull
        private final IExpressionFragment value;
        private final boolean addsFields;
        @Nonnull
        private final Optional<String> name;
        @Nonnull
        private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

        private Part(@Nonnull final IExpressionFragment value, final boolean addsFields,
                     @Nonnull final Optional<String> name) {
            this.value = Objects.requireNonNull(value);
            this.addsFields = addsFields;
            this.name = Objects.requireNonNull(name);
            name.ifPresent(ParserHelpers::checkWritableName);
            Preconditions.checkArgument(!value.type().isVoid(), "void is only a result type");
            Preconditions.checkArgument(!addsFields || (value.type() instanceof IRecordType record
                            && !record.isNullable()),
                    "a part that adds the fields of its value needs a record that is not nullable");
        }

        /**
         * Creates a part that is one field.
         *
         * @param value the value of the field
         * @param name the name of the field, if it has one
         * @return a new part
         */
        @Nonnull
        public static Part field(@Nonnull final IExpressionFragment value, @Nonnull final Optional<String> name) {
            return new Part(value, false, name);
        }

        /**
         * Creates a part that adds the fields of a record.
         *
         * @param value the record, whose type must be a record type that is not nullable
         * @return a new part
         */
        @Nonnull
        public static Part fieldsOf(@Nonnull final IExpressionFragment value) {
            return new Part(value, true, Optional.empty());
        }

        /**
         * {@return the value of the part: the value of the field, or the record whose fields the part adds}
         */
        @Nonnull
        public IExpressionFragment value() {
            return value;
        }

        /**
         * {@return whether the part adds the fields of the record that its value is, rather than one field}
         */
        public boolean addsFields() {
            return addsFields;
        }

        /**
         * {@return the name of the field of a part that is one field, if it has one; empty for a part that adds the
         * fields of a record}
         */
        @Nonnull
        public Optional<String> name() {
            return name;
        }

        /**
         * Returns the fields that the part gives the concatenation: the one field, or the fields of the record, with
         * their names and their numbers.
         *
         * @return the fields in order
         */
        @Nonnull
        public List<IRecordType.Field> fields() {
            if (addsFields) {
                return ((IRecordType)value.type()).fields();
            }
            return ImmutableList.of(new IRecordType.Field(value.type(), name, Optional.empty()));
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            return other instanceof Part that && hashCode() == that.hashCode() && addsFields == that.addsFields
                    && value.equals(that.value) && name.equals(that.name);
        }

        @Override
        public int hashCode() {
            return hashCodeSupplier.get();
        }

        private int computeHashCode() {
            return Objects.hash("record concatenation part", value, addsFields, name);
        }

        @Nonnull
        @Override
        public String toString() {
            return "Part[value=" + value + ", addsFields=" + addsFields + ", name=" + name + "]";
        }
    }
}
