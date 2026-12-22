/*
 * PromoteValueAutoQATest.java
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

import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import org.junit.jupiter.api.Test;


import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for {@link PromoteValue}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class PromoteValueAutoQATest {
    private static final Type INT = Type.primitiveType(Type.TypeCode.INT, false);
    private static final Type LONG = Type.primitiveType(Type.TypeCode.LONG, false);
    private static final Type DOUBLE = Type.primitiveType(Type.TypeCode.DOUBLE, false);
    private static final Type STRING = Type.primitiveType(Type.TypeCode.STRING, false);

    @Test
    void promotionsToDifferentTypesAreNotEqual() {
        // BUG AQA-67: PromoteValue does not override equalsWithoutChildren, so equality ignores promoteToType while
        // hashCode includes it. Spec: Object#hashCode contract; PromoteValue.hashCodeWithoutChildren (330-333) hashes
        // promoteToType; CastValue.equalsWithoutChildren (395-401).
        // promote(x AS LONG) and promote(x AS DOUBLE) compute different values, so they must not be equal
        // BUG: PromoteValue does not override equalsWithoutChildren, so promoteToType is ignored by equals()
        // while hashCodeWithoutChildren() includes it
        final Value in = QuantifiedObjectValue.of(CorrelationIdentifier.of("q"), INT);
        final Value toLong = PromoteValue.inject(in, LONG);
        final Value toDouble = PromoteValue.inject(in, DOUBLE);
        assertThat(toLong.getResultType()).isNotEqualTo(toDouble.getResultType());
        assertThat(toLong).isNotEqualTo(toDouble);
    }
}
