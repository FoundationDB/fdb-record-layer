/*
 * CompareStringsTest.java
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

package com.apple.foundationdb.record.query.expressions;

import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests for {@link Comparisons#compareStrings(String, String)}, which has to agree with the order of the strings'
 * UTF-8 and tuple encodings, i.e. the order in which an index returns them.
 */
class CompareStringsTest {
    // Code points at the edges of the ranges where UTF-16 code unit order and code point order differ.
    private static final int[] INTERESTING_CODE_POINTS = {
            0x0, 0x41, 0x7F, 0x80, 0x7FF, 0x800, 0xD7FF, 0xE000, 0xF8FF, 0xFF5A, 0xFFFD, 0xFFFF,
            0x10000, 0x1F600, 0x1F601, 0x20000, 0x10FFFF
    };

    @Nonnull
    static Stream<Arguments> explicitPairs() {
        return Stream.of(
                // U+FF5A < U+1F600, although String.compareTo puts U+1F600 first
                Arguments.of(fromCodePoints(0xFF5A), fromCodePoints(0x1F600), -1),
                Arguments.of(fromCodePoints(0xFFFF), fromCodePoints(0x10000), -1),
                Arguments.of(fromCodePoints(0xE000), fromCodePoints(0x10FFFF), -1),
                // below the surrogates: plain order
                Arguments.of(fromCodePoints(0xD7FF), fromCodePoints(0xE000), -1),
                // same high surrogate, low surrogates differ
                Arguments.of(fromCodePoints(0x1F600), fromCodePoints(0x1F601), -1),
                // high surrogates differ
                Arguments.of(fromCodePoints(0x1F600), fromCodePoints(0x20000), -1),
                // difference after a common prefix
                Arguments.of(fromCodePoints('a', 0xFF5A), fromCodePoints('a', 0x1F600), -1),
                // a prefix sorts first
                Arguments.of(fromCodePoints(0xFF5A), fromCodePoints(0xFF5A, 0xFF5A), -1),
                Arguments.of(fromCodePoints(0x1F600), fromCodePoints(0x1F600), 0),
                Arguments.of("", "", 0));
    }

    @ParameterizedTest(name = "{0} vs {1}")
    @MethodSource
    void explicitPairs(@Nonnull String s1, @Nonnull String s2, int expectedSign) {
        assertEquals(expectedSign, Integer.signum(Comparisons.compareStrings(s1, s2)));
        assertEquals(-expectedSign, Integer.signum(Comparisons.compareStrings(s2, s1)));
        assertEquals(expectedSign, Integer.signum(utf8Compare(s1, s2)));
    }

    // Unpaired surrogates are not valid UTF-8 or tuple input, but can reach an in-memory comparison through a
    // parameter or literal. They must not throw, and are ordered like the surrogate pair they would start or end.
    @Nonnull
    static Stream<Arguments> unpairedSurrogates() {
        return Stream.of(
                // a lone high surrogate sorts above U+E000–U+FFFF, as a pair would
                Arguments.of(fromCodePoints(0xE000), fromCodePoints(0xD800), -1),
                Arguments.of(fromCodePoints(0xFFFF), fromCodePoints(0xDBFF), -1),
                // a lone low surrogate sorts above any high surrogate it is compared with
                Arguments.of(fromCodePoints(0x1F600), fromCodePoints(0xDC00), -1),
                Arguments.of("a", fromCodePoints(0xDC00), -1),
                // lone surrogates in a common prefix compare equal, so length decides
                Arguments.of(fromCodePoints(0xD800), fromCodePoints(0xD800, 'a'), -1),
                Arguments.of(fromCodePoints(0xD800), fromCodePoints(0xD800), 0),
                Arguments.of(fromCodePoints(0xDC00), fromCodePoints(0xDC00), 0));
    }

    @ParameterizedTest(name = "{0} vs {1}")
    @MethodSource
    void unpairedSurrogates(@Nonnull String s1, @Nonnull String s2, int expectedSign) {
        assertEquals(expectedSign, Integer.signum(Comparisons.compareStrings(s1, s2)));
        assertEquals(-expectedSign, Integer.signum(Comparisons.compareStrings(s2, s1)));
        assertEquals(expectedSign, Integer.signum(Comparisons.compare(s1, s2)));
    }

    @Test
    void tupleLayerRejectsUnpairedSurrogates() {
        // Why an unpaired surrogate can never be stored in an index, whatever order compareStrings gives it.
        assertThrows(IllegalArgumentException.class, () -> Tuple.from(fromCodePoints(0xD800)).pack());
        assertThrows(IllegalArgumentException.class, () -> Tuple.from(fromCodePoints(0xDC00)).pack());
    }

    @Test
    void agreesWithUtf8AndTupleOrder() {
        final Random random = new Random(0x5eed5eedL);
        final List<String> strings = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            final StringBuilder sb = new StringBuilder();
            final int length = random.nextInt(4);
            for (int j = 0; j < length; j++) {
                sb.appendCodePoint(INTERESTING_CODE_POINTS[random.nextInt(INTERESTING_CODE_POINTS.length)]);
            }
            strings.add(sb.toString());
        }
        for (String s1 : strings) {
            for (String s2 : strings) {
                final int expected = Integer.signum(utf8Compare(s1, s2));
                assertEquals(expected, Integer.signum(Comparisons.compareStrings(s1, s2)),
                        () -> "compareStrings disagrees with UTF-8 order for " + toCodePointString(s1) + " and " + toCodePointString(s2));
                assertEquals(expected, Integer.signum(ByteArrayUtil.compareUnsigned(Tuple.from(s1).pack(), Tuple.from(s2).pack())),
                        () -> "tuple order disagrees with UTF-8 order for " + toCodePointString(s1) + " and " + toCodePointString(s2));
            }
        }
    }

    private static int utf8Compare(@Nonnull String s1, @Nonnull String s2) {
        return ByteArrayUtil.compareUnsigned(s1.getBytes(StandardCharsets.UTF_8), s2.getBytes(StandardCharsets.UTF_8));
    }

    @Nonnull
    private static String fromCodePoints(int... codePoints) {
        return new String(codePoints, 0, codePoints.length);
    }

    @Nonnull
    private static String toCodePointString(@Nonnull String s) {
        final StringBuilder sb = new StringBuilder();
        s.codePoints().forEach(cp -> sb.append(String.format("U+%04X ", cp)));
        return sb.toString().trim();
    }
}
