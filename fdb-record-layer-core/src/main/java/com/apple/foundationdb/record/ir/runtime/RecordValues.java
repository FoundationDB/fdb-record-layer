/*
 * RecordValues.java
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

package com.apple.foundationdb.record.ir.runtime;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.query.plan.plans.QueryResult;
import com.apple.foundationdb.tuple.Tuple;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;

/**
 * The two forms of a record at run time. A record is a protobuf message. A record that comes from a stream can also
 * come with the {@link QueryResult} of its element. For a record that a Cascades plan read from the store, the query
 * result holds more than the message: the queried record, with its index entry and its record type, and the primary
 * key. Some plans need these parts: a fetch reads the index entry, and a distinct by primary key reads the primary
 * key. So a record keeps the query result that it came with, and code that reads the record first takes the message
 * out of it, as {@code QuantifiedObjectValue} does in Cascades. FRL-IR does not see the difference: both forms are
 * values of the same record type.
 *
 * <p>An extern function can get a record in either form, so it reads a record with {@link #message}. The elements of
 * a stream are query results. A yield, and an extern that gives the elements of a stream for values, use
 * {@link #element}, so that a record that came with a query result keeps it. A consume, and an extern that gives the
 * elements of a stream to FRL-IR code, use {@link #value}, which keeps the query result only for a record. The extern
 * function {@code withComputed} of the runtime library gives a computed value the parts of the element that it was
 * computed from, see {@link #withComputed}. Its value is a query result whatever the type of the value is, so the
 * runtime library uses it only as the value of a {@code yield}.</p>
 *
 * <p>The Java side of an extern function also builds and reads records of the types of the program: from the values
 * of their fields, see {@link #record}, and from the tuples of the record layer, see {@link #fromTuple}. A record of a
 * key, such as a primary key, gives its tuple, see {@link #toTuple}. A record maps to a tuple field by field, in the
 * order of the fields, as in the tuple form of the values of FRL-IR that a continuation holds.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class RecordValues {
    private RecordValues() {
    }

    /**
     * Builds a record of a record type of a program from the values of its fields, as a record constructor does.
     *
     * @param program the program, whose type repository has a descriptor for the type
     * @param type the record type
     * @param fieldValues the values of the fields, in the order of the fields, in a list that accepts {@code null} for
     *        a nullable field; a record can be in either of its forms
     * @return the message of the record
     */
    @Nonnull
    public static Message record(@Nonnull final ExecutableProgram program, @Nonnull final IRecordType type,
                                 @Nonnull final List<Object> fieldValues) {
        return MessageValues.record(program.typeRepository(), program.cascadesRecordType(type), fieldValues);
    }

    /**
     * Reads a field of a record of a record type of a program, as a field access does.
     *
     * @param program the program
     * @param type the record type
     * @param record the record, in either of its forms
     * @param ordinal the position of the field in the fields of the type
     * @return the value of the field, or {@code null} if a nullable field is not set
     */
    @Nullable
    public static Object field(@Nonnull final ExecutableProgram program, @Nonnull final IRecordType type,
                               @Nonnull final Object record, final int ordinal) {
        return MessageValues.field(message(record), program.cascadesRecordType(type), ordinal);
    }

    /**
     * Returns the record whose fields are the items of a tuple of the record layer, in order, such as the key or the
     * value of an index entry. A nested tuple is a nested record or an array, and a versionstamp is a version.
     *
     * @param program the program, whose type repository has descriptors for the record types
     * @param type the record type, with one field for each item of the tuple
     * @param tuple the tuple
     * @return the message of the record
     * @throws IllegalArgumentException if the tuple does not have one item for each field
     */
    @Nonnull
    public static Message fromTuple(@Nonnull final ExecutableProgram program, @Nonnull final IRecordType type,
                                    @Nonnull final Tuple tuple) {
        return (Message)Objects.requireNonNull(TupleValues.decode(type, tuple, program));
    }

    /**
     * Returns the tuple of the record layer for a key, such as a primary key: the items of a record in the order of
     * its fields, or the single item of a value of another type. A nested record is a nested tuple.
     *
     * @param program the program
     * @param type the type of the key, which has a tuple form
     * @param key the key, which is not {@code null}
     * @return the tuple
     */
    @Nonnull
    public static Tuple toTuple(@Nonnull final ExecutableProgram program, @Nonnull final IType type,
                                @Nonnull final Object key) {
        final Object item = TupleValues.encode(type, key, program);
        return type instanceof IRecordType ? (Tuple)Objects.requireNonNull(item) : Tuple.from(item);
    }

    /**
     * Returns the message of a record value.
     *
     * @param record a record value: a message, or the query result that the record came with from a stream
     * @return the message of the record
     */
    @Nonnull
    public static Message message(@Nonnull final Object record) {
        return record instanceof QueryResult result ? result.getMessage() : (Message)record;
    }

    /**
     * Returns a value without the query result that it can have come with from a stream.
     *
     * @param value a value
     * @return the datum of the query result, or the value itself if it came with none
     */
    @Nullable
    public static Object datum(@Nullable final Object value) {
        return value instanceof QueryResult result ? result.getDatum() : value;
    }

    /**
     * Returns the element of a stream for a value: the query result that the value came with from a stream, or else a
     * new query result that holds only the value, as Cascades creates one for a computed value.
     *
     * @param value a value
     * @return the element of a stream for the value
     */
    @Nonnull
    public static QueryResult element(@Nullable final Object value) {
        return value instanceof QueryResult result ? result : QueryResult.ofComputed(value);
    }

    /**
     * Returns the value that FRL-IR code gets for an element of a stream: the element itself for a record or a union
     * value that came with the parts of a query result, the queried record or the primary key, so that a yield of the
     * value keeps them, and the datum of the element otherwise. A value of another type is always the datum, because FRL-IR code
     * and extern functions read only a record in either form, see {@link #message}.
     *
     * @param element an element of a stream
     * @param elementType the element type of the stream
     * @return the element for a record that has parts, and its datum otherwise
     */
    @Nullable
    public static Object value(@Nonnull final QueryResult element, @Nonnull final IType elementType) {
        final boolean hasParts = element.getQueriedRecord() != null || element.getPrimaryKey() != null;
        // a union value keeps the parts of its element too, since its member can be a record from the store
        return (elementType instanceof IRecordType || elementType instanceof IUnionType) && element.getDatum() != null
                && hasParts
                ? element
                : element.getDatum();
    }

    /**
     * Gives a value that was computed from an element of a stream the parts of the element, as
     * {@link QueryResult#withComputed} does for the results of {@code RecordQueryMapPlan}: the queried record and the
     * primary key of the element, with the computed value as the datum. This is the run time of the extern function
     * {@code withComputed} of the module {@code Streams} of the runtime library.
     *
     * @param element the element that the value was computed from
     * @param computed the computed value; if it came with a query result itself, only its datum counts
     * @return the query result of the element with the computed value as the datum, or the computed value itself if
     *         the element came with no query result
     */
    @Nullable
    public static Object withComputed(@Nullable final Object element, @Nullable final Object computed) {
        if (element instanceof QueryResult result) {
            return result.withComputed(datum(computed));
        }
        return computed;
    }
}
