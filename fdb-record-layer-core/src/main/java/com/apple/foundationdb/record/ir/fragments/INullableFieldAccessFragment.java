/*
 * INullableFieldAccessFragment.java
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
 * A nullable field access, {@code x?.name} or {@code x?.0}, as in Kotlin: an access to a field of a nullable record,
 * which gives null if the record is null, and otherwise the field. A field access of Cascades, {@code FieldValue},
 * gives null for a null record in the same way, so a plan that reads a field of a nullable record, as after
 * {@code ON EMPTY NULL}, takes this access. As for an {@link IFieldAccessFragment}, the fragment holds the ordinal of
 * the field.
 *
 * <p>The record must be nullable: a record that is not nullable takes an {@link IFieldAccessFragment}. The type of
 * the access is the type of the field made nullable, once, so a field that is nullable already keeps its type.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class INullableFieldAccessFragment implements IExpressionFragment {
    @Nonnull
    private final IExpressionFragment record;
    private final int ordinal;
    @Nonnull
    private final IType type;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    /**
     * Creates a nullable access to a field.
     *
     * @param record the record, which must be of a nullable record type
     * @param ordinal the position of the field in the record type, starting at 0; the type of the field must be able
     *        to be nullable
     */
    public INullableFieldAccessFragment(@Nonnull final IExpressionFragment record, final int ordinal) {
        this.record = Objects.requireNonNull(record);
        this.ordinal = ordinal;
        Preconditions.checkArgument(record.type() instanceof IRecordType recordType && recordType.isNullable(),
                "a nullable field access needs a nullable record; a record that is not nullable takes a field access");
        Preconditions.checkArgument(ordinal >= 0 && ordinal < ((IRecordType)record.type()).fields().size(),
                "a field access needs the ordinal of a field of the record");
        final IType fieldType = field().type();
        Preconditions.checkArgument(!fieldType.isVoid() && !(fieldType instanceof IStreamType)
                        && !(fieldType instanceof IMetaType) && !(fieldType instanceof ITagType)
                        && !(fieldType instanceof ITagsType),
                "a nullable field access needs a field whose type can be nullable");
        this.type = fieldType.withNullability(true);
    }

    /**
     * {@return the record whose field the fragment accesses, which can be null}
     */
    @Nonnull
    public IExpressionFragment record() {
        return record;
    }

    /**
     * {@return the position of the field in the record type, starting at 0}
     */
    public int ordinal() {
        return ordinal;
    }

    /**
     * Returns the field that the fragment accesses.
     *
     * @return the field at the ordinal of the access
     */
    @Nonnull
    public IRecordType.Field field() {
        // the constructor checks that the record is of a record type with a field at the ordinal
        return ((IRecordType)record.type()).fields().get(ordinal);
    }

    /**
     * {@return the type of the field made nullable, since the access gives null for a null record}
     */
    @Nonnull
    @Override
    public IType type() {
        return type;
    }

    @Override
    public <R> R accept(@Nonnull final IExpressionVisitor<R> visitor) {
        return visitor.visitNullableFieldAccess(this);
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof INullableFieldAccessFragment that && hashCode() == that.hashCode()
                && record.equals(that.record) && ordinal == that.ordinal;
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        return Objects.hash("nullable field access", record, ordinal);
    }

    @Nonnull
    @Override
    public String toString() {
        return "INullableFieldAccessFragment[record=" + record + ", ordinal=" + ordinal + "]";
    }
}
