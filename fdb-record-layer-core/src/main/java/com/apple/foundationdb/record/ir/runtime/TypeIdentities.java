/*
 * TypeIdentities.java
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
import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IExternType;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IMetaType;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.ITagType;
import com.apple.foundationdb.record.ir.fragments.ITagsType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.IUnionType;
import com.apple.foundationdb.record.ir.fragments.IVectorType;
import com.apple.foundationdb.record.ir.fragments.ParserHelpers;
import com.google.common.base.Verify;

import javax.annotation.Nonnull;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The identity of a type: a number that is the same for equal types, in every program and in every run, and different
 * for different types, except for a collision of probability about 2^-64 for two types. It is the tag of a member of a
 * regular union, whose tags are its member types, see {@link UnionValue}, so a continuation can store it.
 *
 * <p>The identity is the first 8 bytes of the SHA-256 of the canonical text of the type, see {@link #canonicalText}. The
 * canonical text is the text of the type in FRL-IR syntax with two differences: an extern type is written with its
 * full name, the name of its package, its module, and its name, so that two extern types of the same name in two
 * packages differ; and the members of a union are written in an order that depends only on the members, since the
 * members of a union are a set. {@link ExecutableProgram} computes the identity of a type once and keeps it.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class TypeIdentities {
    private TypeIdentities() {
    }

    /**
     * Returns the identity of a type.
     *
     * @param type a type without type parameters
     * @return the first 8 bytes of the SHA-256 of the canonical text of the type, as a number
     */
    public static long identity(@Nonnull final IType type) {
        final MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (final NoSuchAlgorithmException e) {
            // every Java platform implements SHA-256
            throw new IllegalStateException(e);
        }
        final byte[] hash = digest.digest(canonicalText(type).getBytes(StandardCharsets.UTF_8));
        return ByteBuffer.wrap(hash, 0, Long.BYTES).getLong();
    }

    /**
     * Returns the canonical text of a type, see {@link TypeIdentities}.
     *
     * @param type a type without type parameters
     * @return the canonical text
     */
    @Nonnull
    public static String canonicalText(@Nonnull final IType type) {
        final String nullable = type.isNullable() ? "?" : "";
        if (type instanceof IPrimitiveType || type instanceof IVectorType || type instanceof IEnumType) {
            // these types contain no other types, so their text is canonical
            return type.toString();
        }
        if (type instanceof IExternType externType) {
            return fullName(externType) + nullable;
        }
        if (type instanceof IArrayType arrayType) {
            return "[" + canonicalText(arrayType.elementType()) + "]" + nullable;
        }
        if (type instanceof IRecordType recordType) {
            return recordType.fields()
                    .stream()
                    .map(field -> field.name()
                            .map(name -> ParserHelpers.writeName(name)
                                    + field.number().map(number -> "(" + number + ")").orElse("") + ": ")
                            .orElse("") + canonicalText(field.type()))
                    .collect(Collectors.joining(", ", "record<", ">")) + nullable;
        }
        if (type instanceof IFunctionType functionType) {
            return functionType.parameterTypes()
                    .stream()
                    .map(TypeIdentities::canonicalText)
                    .collect(Collectors.joining(", ", "function<", ", "))
                    + canonicalText(functionType.resultType()) + ">" + nullable;
        }
        if (type instanceof IStreamType streamType) {
            return "stream<" + canonicalText(streamType.elementType()) + ">";
        }
        if (type instanceof IMetaType metaType) {
            return "meta<" + canonicalText(metaType.type()) + ">";
        }
        if (type instanceof IUnionType unionType) {
            return unionText(unionType) + nullable;
        }
        if (type instanceof ITagType tagType) {
            return "tag<" + canonicalText(tagType.union()) + ", " + canonicalText(tagType.member()) + ">";
        }
        if (type instanceof ITagsType tagsType) {
            return "tags<" + canonicalText(tagsType.union()) + ", " + canonicalText(tagsType.subUnion()) + ">";
        }
        Verify.verify(type instanceof IGenericType);
        throw new IllegalArgumentException("a type parameter has no identity");
    }

    /**
     * Returns the canonical text of a union without its nullability: the members in the order of their numbers for a
     * tagged union, and in the order of their canonical texts for a regular union.
     */
    @Nonnull
    private static String unionText(@Nonnull final IUnionType union) {
        if (union.isRegular()) {
            return union.memberTypes()
                    .stream()
                    .map(TypeIdentities::canonicalText)
                    .sorted()
                    .collect(Collectors.joining(" | ", "union<", ">"));
        }
        return union.taggedMembers()
                .entrySet()
                .stream()
                .sorted(Comparator.comparingInt((Map.Entry<IEnumType.Value, IType> entry) -> entry.getKey().number()))
                .map(entry -> "." + ParserHelpers.writeName(entry.getKey().name()) + ": "
                        + canonicalText(entry.getValue()))
                .collect(Collectors.joining(", ",
                        "union<" + union.discriminator().orElseThrow() + "> { ", " }"));
    }

    /**
     * Returns the full name of an extern type: the name of its package, its module, and its name, separated by dots.
     */
    @Nonnull
    private static String fullName(@Nonnull final IExternType type) {
        final IPackageStatementFragment packageStatement = type.declaration().packageStatement();
        final String packageName = packageStatement == null
                ? ""
                : packageStatement.name().stream().map(ParserHelpers::writeName).collect(Collectors.joining(".")) + ".";
        final String module = type.declaration().module().map(m -> ParserHelpers.writeName(m.name()) + ".").orElse("");
        return packageName + module + ParserHelpers.writeName(type.name());
    }
}
