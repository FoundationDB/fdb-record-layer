/*
 * ParseHelpersAutoQATest.java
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

package com.apple.foundationdb.relational.recordlayer.query;

import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.exceptions.UncheckedRelationalException;
import org.junit.jupiter.api.Test;

import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class ParseHelpersAutoQATest {

    @Test
    void parseDecimalExponentWithoutDecimalPoint() {
        // BUG AQA-92: ParseHelpers.parseDecimal only uses the floating-point branch when the text has a '.', so 1E5
        // goes to Long.parseLong and throws NumberFormatException. Spec: RelationalLexer.g4 REAL_LITERAL ("DEC_DIGIT+
        // EXPONENT_NUM_PART"); ISO/IEC 9075-2 5.3 approximate numeric literal.
        // REAL_LITERAL accepts an exponent without a decimal point (e.g. 1E5); it must parse as an approximate number
        assertEquals(100000.0d, ParseHelpers.parseDecimal("1E5"));
    }

    @Test
    void syntaxErrorAtEndOfQueryWithTrailingNewline() {
        // BUG AQA-93: ParseHelpers.underlineParsingError uses input.split("\n"), which drops trailing empty lines, so
        // an error on the last (empty) line throws ArrayIndexOutOfBoundsException. Spec: QueryParser
        // withParseErrorHandling throws RelationalException with ErrorCode.SYNTAX_ERROR for syntax errors.
        // a syntax error at the end of a query that ends with a newline must be reported as a SYNTAX_ERROR
        final RelationalException exception = assertThrows(RelationalException.class,
                () -> QueryParser.parse("SELECT * FROM\n"));
        assertEquals(ErrorCode.SYNTAX_ERROR, exception.getErrorCode());
    }

    @Test
    void parseIntervalLiteralMinimumMillis() {
        // an interval of exactly Long.MIN_VALUE milliseconds fits in a long and must not be rejected as an overflow
        assertEquals(Long.MIN_VALUE,
                ParseHelpers.parseIntervalLiteral("-9223372036854775.808", false, ChronoUnit.SECONDS, null));
    }

    @Test
    void parseBytesOddLengthHexAndStartsWithPadding() {
        // an odd-length X'' literal is rejected, while XSTARTSWITH_ pads the last nibble with zero
        final UncheckedRelationalException exception = assertThrows(UncheckedRelationalException.class,
                () -> ParseHelpers.parseBytes("X'ABC'"));
        assertEquals(ErrorCode.INVALID_BINARY_REPRESENTATION, exception.unwrap().getErrorCode());
        assertArrayEquals(new byte[] {(byte)0xAB, (byte)0xC0}, ParseHelpers.parseBytes("XSTARTSWITH_'ABC'"));
    }
}
