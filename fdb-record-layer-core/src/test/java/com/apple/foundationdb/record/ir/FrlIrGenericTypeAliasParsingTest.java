/*
 * FrlIrGenericTypeAliasParsingTest.java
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

package com.apple.foundationdb.record.ir;

import com.apple.foundationdb.record.ir.fragments.IArrayType;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionType;
import com.apple.foundationdb.record.ir.fragments.IGenericType;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITypeAliasFragment;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.stream.Stream;

import static com.apple.foundationdb.record.ir.FrlIrParsing.parseProgram;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for parsing FRL-IR generic type aliases, {@code typealias pair<T> = record<first: T, second: T>}. A use of such
 * an alias gives a type argument for each type parameter, {@code pair<int>}, and it stands for the type of the alias
 * with the type arguments in place of the type parameters. Most tests read the types of an extern function, because
 * its signature shows the types that the uses stand for.
 */
class FrlIrGenericTypeAliasParsingTest {
    private static final IType INT = new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    private static final IType STRING = new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    private static final IGenericType T = new IGenericType("T", false);
    private static final IGenericType U = new IGenericType("U", false);

    /**
     * A generic alias of a record with two fields of the type of its type parameter.
     */
    private static final String PAIR = "typealias pair<T> = record<first: T, second: T>\n";

    @Test
    void parseProgramGenericTypeAliasHasTypeParameters() {
        // the type of the alias is in terms of its type parameter
        assertThat(parseProgram(PAIR).statements())
                .containsExactly(new ITypeAliasFragment("pair", ImmutableList.of(T), pairOf(T), null));
        // a line break can follow the name and the type parameters
        assertThat(parseProgram("typealias pair\n<T>\n= record<first: T, second: T>").statements())
                .containsExactly(new ITypeAliasFragment("pair", ImmutableList.of(T), pairOf(T), null));
    }

    @Nonnull
    static Stream<Arguments> usesOfGenericTypeAliases() {
        final IRecordType entry = new IRecordType(false, ImmutableList.of(IRecordType.Field.of(STRING, "key"),
                IRecordType.Field.of(INT.withNullability(true), "value")));
        final IRecordType maybeInt =
                new IRecordType(false, ImmutableList.of(IRecordType.Field.of(INT.withNullability(true), "value")));
        return Stream.of(
                // the type arguments take the places of the type parameters
                Arguments.of(PAIR + "extern func f(_ p: pair<int>) -> pair<string>",
                        function(ImmutableList.of(pairOf(INT)), pairOf(STRING))),
                // an alias can have several type parameters, and a type argument can be nullable where its type
                // parameter occurs without a ?
                Arguments.of("typealias entry<K, V> = record<key: K, value: V>\n"
                                + "extern func f(_ e: entry<string, int?>) -> int",
                        function(ImmutableList.of(entry), INT)),
                // a type parameter that occurs as T? makes its type argument nullable
                Arguments.of("typealias maybe<T> = record<value: T?>\nextern func f(_ m: maybe<int>) -> int",
                        function(ImmutableList.of(maybeInt), INT)),
                // the type of an alias can use another generic alias
                Arguments.of(PAIR + "typealias pairs<T> = [pair<T>]\nextern func f(_ ps: pairs<int>) -> int",
                        function(ImmutableList.of(new IArrayType(false, pairOf(INT))), INT)),
                // a use can be made nullable if its type is not nullable
                Arguments.of(PAIR + "extern func f(_ p: pair<int>?) -> int",
                        function(ImmutableList.of(pairOf(INT).withNullability(true)), INT)),
                // a type argument can be a type parameter of a generic function
                Arguments.of(PAIR + "extern func first<U>(_ p: pair<U>) -> U",
                        function(ImmutableList.of(pairOf(U)), U)),
                // a type parameter of the alias hides a type of the same name in the type of the alias only
                Arguments.of("typealias T = string\ntypealias list<T> = [T]\n"
                                + "extern func f(_ l: list<int>, _ t: T) -> int",
                        function(ImmutableList.of(new IArrayType(false, INT), STRING), INT)),
                // a type parameter can be part of a stream type or a function type
                Arguments.of("typealias rows<T> = stream<T>\ntypealias mapper<T> = (T) -> T\n"
                                + "extern func f(_ r: rows<int>, _ m: mapper<string>) -> int",
                        function(ImmutableList.of(new IStreamType(INT),
                                new IFunctionType(false, ImmutableList.of(STRING), STRING)), INT)));
    }

    @ParameterizedTest
    @MethodSource("usesOfGenericTypeAliases")
    void parseProgramUseOfGenericTypeAliasIsTypeWithTypeArguments(@Nonnull final String text,
                                                                 @Nonnull final IFunctionType expected) {
        assertThat(lastFunction(text).type()).isEqualTo(expected);
    }

    @Test
    void parseProgramValueOfGenericTypeAliasIsValueOfItsType() {
        // a record constructor takes its type from the use of the alias
        final IExpressionFragment pair = lastExpression(PAIR + "let p: pair<int> = (first: 1, second: 2)\np");
        assertThat(pair.type()).isEqualTo(pairOf(INT));
        // a call of a generic function infers its type argument through the alias
        final IExpressionFragment first = lastExpression(PAIR
                + "func first<U>(_ p: pair<U>) -> U { p.first }\nfirst((first: \"a\", second: \"b\"))");
        assertThat(first.type()).isEqualTo(STRING);
    }

    @Test
    void parseProgramGenericTypeAliasCanBeMemberOfModule() {
        final List<IStatementFragment> statements = parseProgram("""
                package com.apple
                module Try {
                    typealias of<T> = record<value: T?, failure: string?>
                    extern func get<T>(_ t: of<T>) -> T
                }
                extern func f(_ t: Try.of<int>) -> int
                import com.apple.Try.of
                extern func g(_ t: of<string>) -> int
                import com.apple.Try.of as attempt
                extern func h(_ t: attempt<int>) -> int""").statements();
        // outside of the module, the qualified name names the alias, and so does the name of an import
        assertThat(((IFunctionFragment)statements.get(2)).type())
                .isEqualTo(function(ImmutableList.of(tryOf(INT)), INT));
        assertThat(((IFunctionFragment)statements.get(4)).type())
                .isEqualTo(function(ImmutableList.of(tryOf(STRING)), INT));
        assertThat(((IFunctionFragment)statements.get(6)).type())
                .isEqualTo(function(ImmutableList.of(tryOf(INT)), INT));
    }

    @Test
    void printGenericTypeAliasWritesTypeParameters() {
        assertThat(FrlIrPrinter.print(parseProgram(PAIR))).contains("typealias pair<T> = record<first: T, second: T>");
    }

    @Nonnull
    static Stream<Arguments> invalidGenericTypeAliases() {
        final String typeArguments =
                "a type that names a type alias gives one type argument for each type parameter of the alias";
        final String aliasesOnly = "only a generic type alias takes type arguments";
        return Stream.of(
                // a use gives every type argument, and no more
                Arguments.of(PAIR + "extern func f(_ p: pair) -> int", typeArguments),
                Arguments.of(PAIR + "extern func f(_ p: pair<int, int>) -> int", typeArguments),
                // the other named types take no type arguments
                Arguments.of("typealias row = int\nextern func f(_ r: row<int>) -> int", aliasesOnly),
                Arguments.of("extern type range\nextern func f(_ r: range<int>) -> int", aliasesOnly),
                Arguments.of("extern func f<T>(_ x: T<int>) -> int", aliasesOnly),
                // a type argument cannot be nullable where its type parameter occurs as T?
                Arguments.of("typealias maybe<T> = record<value: T?>\nextern func f(_ m: maybe<int?>) -> int",
                        "a type argument cannot be nullable where its type parameter occurs as T? in the type of "
                                + "the alias, since that type would be nullable twice"),
                // a use cannot be made nullable if its type is nullable
                Arguments.of("typealias opt<T> = T?\nextern func f(_ o: opt<int>?) -> int",
                        "a type can be made nullable only once"),
                // each type parameter occurs in the type, and the type parameters have distinct names
                Arguments.of("typealias unused<T> = int", "each type parameter of a type alias must occur in its type"),
                Arguments.of("typealias twice<T, T> = [T]", "duplicate type parameter"),
                // the type parameters of an alias in a generic function must not have the names of those of the
                // function
                Arguments.of("func f<T>(_ x: T) -> int {\n    typealias list<T> = [T]\n    return 1\n}",
                        "a type parameter must not have the name of a type parameter of an enclosing function"),
                // a type parameter of an alias is a type in the type of the alias only
                Arguments.of("typealias list<T> = [T]\nextern func f(_ x: T) -> int", "unknown type"));
    }

    @ParameterizedTest
    @MethodSource("invalidGenericTypeAliases")
    void parseProgramInvalidGenericTypeAliasFails(@Nonnull final String text, @Nonnull final String message) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class).hasMessage(message);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // a value of a use is a value of its type
            PAIR + "let p: pair<int> = (first: 1, second: \"a\")",
            // no line break can come before the type arguments of a use
            PAIR + "extern func f(_ p: pair\n<int>) -> int",
            // an alias is in scope from the next statement on, so its type cannot use it
            "typealias list<T> = [list<T>]",
    })
    void parseProgramInvalidUseOfGenericTypeAliasFails(@Nonnull final String text) {
        assertThatThrownBy(() -> parseProgram(text)).isInstanceOf(IllegalArgumentException.class);
    }

    @Nonnull
    private static IRecordType pairOf(@Nonnull final IType type) {
        return new IRecordType(false,
                ImmutableList.of(IRecordType.Field.of(type, "first"), IRecordType.Field.of(type, "second")));
    }

    @Nonnull
    private static IRecordType tryOf(@Nonnull final IType type) {
        return new IRecordType(false, ImmutableList.of(IRecordType.Field.of(type.withNullability(true), "value"),
                IRecordType.Field.of(STRING.withNullability(true), "failure")));
    }

    @Nonnull
    private static IFunctionType function(@Nonnull final List<IType> parameterTypes, @Nonnull final IType resultType) {
        return new IFunctionType(false, parameterTypes, resultType);
    }

    @Nonnull
    private static IFunctionFragment lastFunction(@Nonnull final String text) {
        final List<IStatementFragment> statements = parseProgram(text).statements();
        return (IFunctionFragment)statements.get(statements.size() - 1);
    }

    @Nonnull
    private static IExpressionFragment lastExpression(@Nonnull final String text) {
        final List<IStatementFragment> statements = parseProgram(text).statements();
        final IStatementFragment last = statements.get(statements.size() - 1);
        return last instanceof IAssignmentFragment assignment ? assignment.expression() : (IExpressionFragment)last;
    }
}
