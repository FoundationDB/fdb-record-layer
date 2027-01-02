/*
 * TypeIdentitiesTest.java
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

import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static com.apple.foundationdb.record.ir.FrlIrParsing.parseType;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the identities of types, the tags of the members of regular unions at run time, see
 * {@link TypeIdentities}.
 */
class TypeIdentitiesTest {
    @Test
    void identityOfEqualTypesIsEqual() {
        final String text = "record<id(1): int, name: string?, tags: [string], score: double?>?";
        assertThat(TypeIdentities.identity(parseType(text))).isEqualTo(TypeIdentities.identity(parseType(text)));
    }

    @Test
    void identityOfUnionDoesNotDependOnOrderOfMembers() {
        assertThat(TypeIdentities.identity(parseType("int | string | bigint")))
                .isEqualTo(TypeIdentities.identity(parseType("bigint | int | string")));
        assertThat(TypeIdentities.identity(parseType("union<enum<A, B>> { .A: int, .B: string }")))
                .isEqualTo(TypeIdentities.identity(parseType("union<enum<A, B>> { .B: string, .A: int }")));
    }

    @Test
    void identityOfDifferentTypesDiffers() {
        assertThat(TypeIdentities.identity(parseType("int"))).isNotEqualTo(TypeIdentities.identity(parseType("int?")));
        assertThat(TypeIdentities.identity(parseType("record<a: int>")))
                .isNotEqualTo(TypeIdentities.identity(parseType("record<b: int>")));
        assertThat(TypeIdentities.identity(parseType("record<a(1): int>")))
                .isNotEqualTo(TypeIdentities.identity(parseType("record<a(2): int>")));
        // a name with a colon and a space cannot make two records have the same text
        assertThat(TypeIdentities.canonicalText(parseType("record<`a: int, b`: int>")))
                .isNotEqualTo(TypeIdentities.canonicalText(parseType("record<a: int, b: int>")));
    }

    @Test
    void identityOfExternTypeDependsOnItsPackage() {
        // two extern types of the same name in two packages are two types, with two identities
        final IType first = externParameter("package com.first\nextern type range\nextern func f(_ r: range) -> void");
        final IType second = externParameter("package com.second\n"
                + "extern type range\nextern func f(_ r: range) -> void");
        assertThat(first.toString()).isEqualTo(second.toString());
        assertThat(TypeIdentities.canonicalText(first)).isEqualTo("com.first.range");
        assertThat(TypeIdentities.identity(first)).isNotEqualTo(TypeIdentities.identity(second));
    }

    @Nonnull
    private static IType externParameter(@Nonnull final String text) {
        return ((IFunctionDeclarationFragment)parseProgram(text).statements().get(2)).parameters().get(0).type();
    }
}
