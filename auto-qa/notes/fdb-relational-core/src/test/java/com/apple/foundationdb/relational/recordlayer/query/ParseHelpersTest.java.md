# Notes: fdb-relational-core/src/test/java/com/apple/foundationdb/relational/recordlayer/query/ParseHelpersTest.java
## Visits
- 2026-12-30 2325a7344aaf43298739287d362b9246686fee60
## Production code
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/ParseHelpers.java
- fdb-relational-core/src/main/java/com/apple/foundationdb/relational/recordlayer/query/QueryParser.java (ErrorStringifier calls underlineParsingError)
- fdb-relational-core/src/main/antlr/RelationalLexer.g4 (DECIMAL_LITERAL / REAL_LITERAL / bytes literals)
## Explored
- parseDecimal with exponent and no decimal point ("1E5", a valid REAL_LITERAL): CANDIDATE BUG, NumberFormatException (falls into the integer branch because it only checks for '.')
- underlineParsingError at EOF of a query ending in "\n": CANDIDATE BUG, ArrayIndexOutOfBoundsException (String.split drops the trailing empty line) instead of SYNTAX_ERROR
- parseIntervalLiteral of exactly Long.MIN_VALUE ms ("-9223372036854775.808" SECOND): PASS (negation happens on Duration before toMillis)
- parseIntervalLiteral overflow paths (huge leading/trailing fields): read code, all ArithmeticException/NumberFormatException mapped to INTERVAL_FIELD_OVERFLOW
- parseBytes odd-length X'' (rejected INVALID_BINARY_REPRESENTATION) and XSTARTSWITH_ padding: PASS
## Rejected
- none
## Untried
- parseDecimal of an integer literal larger than Long.MAX_VALUE (e.g. SELECT 99999999999999999999): NumberFormatException escapes unwrapped; check what SQL error the user sees (needs a yamsql/FDB test)
- parseDecimal("1E5f") / "1E5d" (REAL_LITERAL with type modifier and no dot): same root cause as the 1E5 bug, also hits the integer branch
- Interval seconds "1." (SQL standard allows <seconds integer value> <period> with no fraction) is rejected as INVALID_INTERVAL_FORMAT
- Interval fraction "1.1230" (trailing zero, 4 digits) rejected with UNSUPPORTED_OPERATION although it is ms precision
- underlineParsingError with "\r\n" line endings (the error line keeps a trailing '\r'), and with a multi-line token
- parseBytes("x'") direct call -> StringIndexOutOfBoundsException (only if the lexer can produce such text; it likely cannot)
