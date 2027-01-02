/*
 * IFragmentTest.java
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

import com.apple.foundationdb.half.Half;
import com.apple.foundationdb.record.RecordCursor;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the contract of {@link IFragment}: fragments with equal parts are equal and have the same stable hash code,
 * fragments that differ in one part are not equal, and the constructors reject fragments that are not well-formed.
 */
class IFragmentTest {
    /**
     * The visit method of each kind of statement and expression, by the class of its fragments.
     */
    private static final ImmutableMap<Class<?>, String> VISIT_METHODS = ImmutableMap.<Class<?>, String>builder()
            .put(ILiteralFragment.class, "visitLiteral")
            .put(IVariableReferenceFragment.class, "visitVariableReference")
            .put(IResolvedLocalReferenceFragment.class, "visitResolvedLocalReference")
            .put(IResolvedCaptureReferenceFragment.class, "visitResolvedCaptureReference")
            .put(IFunctionReferenceFragment.class, "visitFunctionReference")
            .put(IFunctionCallFragment.class, "visitFunctionCall")
            .put(IFieldAccessFragment.class, "visitFieldAccess")
            .put(INullableFieldAccessFragment.class, "visitNullableFieldAccess")
            .put(ISubscriptFragment.class, "visitSubscript")
            .put(IRecordConstructorFragment.class, "visitRecordConstructor")
            .put(IRecordConcatenationFragment.class, "visitRecordConcatenation")
            .put(IArrayConstructorFragment.class, "visitArrayConstructor")
            .put(IMetaConstructorFragment.class, "visitMetaConstructor")
            .put(ITagConstructorFragment.class, "visitTagConstructor")
            .put(ITagsConstructorFragment.class, "visitTagsConstructor")
            .put(IUnionConstructorFragment.class, "visitUnionConstructor")
            .put(INarrowingFragment.class, "visitNarrowing")
            .put(INullableFragment.class, "visitNullable")
            .put(IClosureFragment.class, "visitClosure")
            .put(IResolvedClosureFragment.class, "visitResolvedClosure")
            .put(IStreamBlockFragment.class, "visitStreamBlock")
            .put(IResolvedStreamBlockFragment.class, "visitResolvedStreamBlock")
            .put(ILetFragment.class, "visitLet")
            .put(IResolvedLetFragment.class, "visitResolvedLet")
            .put(IIfFragment.class, "visitIf")
            .put(IBlockStatementFragment.class, "visitBlockStatement")
            .put(IIfLetFragment.class, "visitIfLet")
            .put(IResolvedIfLetFragment.class, "visitResolvedIfLet")
            .put(ISwitchFragment.class, "visitSwitch")
            .put(IForFragment.class, "visitFor")
            .put(IResolvedForFragment.class, "visitResolvedFor")
            .put(IConsumeFragment.class, "visitConsume")
            .put(IResolvedConsumeFragment.class, "visitResolvedConsume")
            .put(IReturnFragment.class, "visitReturn")
            .put(IYieldFragment.class, "visitYield")
            .put(IYieldBreakFragment.class, "visitYieldBreak")
            .put(IContinueFragment.class, "visitContinue")
            .put(IVarFragment.class, "visitVar")
            .put(IResolvedVarFragment.class, "visitResolvedVar")
            .put(IAssignmentFragment.class, "visitAssignment")
            .put(IResolvedAssignmentFragment.class, "visitResolvedAssignment")
            .put(IWhileFragment.class, "visitWhile")
            .put(IBreakFragment.class, "visitBreak")
            .put(IContinueLoopFragment.class, "visitContinueLoop")
            .put(IFunctionDefinitionFragment.class, "visitDeclaration")
            .put(IFunctionDeclarationFragment.class, "visitDeclaration")
            .put(IOverloadedFunctionBlockFragment.class, "visitDeclaration")
            .put(IFunctionTemplateFragment.class, "visitDeclaration")
            .put(ITypeDeclarationFragment.class, "visitDeclaration")
            .put(ITypeAliasFragment.class, "visitDeclaration")
            .put(IPackageStatementFragment.class, "visitDeclaration")
            .put(IModuleFragment.class, "visitDeclaration")
            .put(IModuleBlockFragment.class, "visitDeclaration")
            .put(IImportFragment.class, "visitDeclaration")
            .build();

    /**
     * A visitor that gives the name of the method that a fragment calls.
     */
    private static final IStatementVisitor<String> NAMING_STATEMENT_VISITOR = new IStatementVisitor<>() {
        @Override
        public String visitExpression(@Nonnull final IExpressionFragment expression) {
            return "visitExpression";
        }

        @Override
        public String visitLet(@Nonnull final ILetFragment let) {
            return "visitLet";
        }

        @Override
        public String visitResolvedLet(@Nonnull final IResolvedLetFragment let) {
            return "visitResolvedLet";
        }

        @Override
        public String visitVar(@Nonnull final IVarFragment var) {
            return "visitVar";
        }

        @Override
        public String visitResolvedVar(@Nonnull final IResolvedVarFragment var) {
            return "visitResolvedVar";
        }

        @Override
        public String visitAssignment(@Nonnull final IAssignmentFragment assignment) {
            return "visitAssignment";
        }

        @Override
        public String visitResolvedAssignment(@Nonnull final IResolvedAssignmentFragment assignment) {
            return "visitResolvedAssignment";
        }

        @Override
        public String visitWhile(@Nonnull final IWhileFragment loop) {
            return "visitWhile";
        }

        @Override
        public String visitBreak(@Nonnull final IBreakFragment aBreak) {
            return "visitBreak";
        }

        @Override
        public String visitContinueLoop(@Nonnull final IContinueLoopFragment aContinue) {
            return "visitContinueLoop";
        }

        @Override
        public String visitIf(@Nonnull final IIfFragment anIf) {
            return "visitIf";
        }

        @Nonnull
        @Override
        public String visitBlockStatement(@Nonnull final IBlockStatementFragment blockStatement) {
            return "visitBlockStatement";
        }

        @Override
        public String visitIfLet(@Nonnull final IIfLetFragment ifLet) {
            return "visitIfLet";
        }

        @Override
        public String visitResolvedIfLet(@Nonnull final IResolvedIfLetFragment ifLet) {
            return "visitResolvedIfLet";
        }

        @Override
        public String visitSwitch(@Nonnull final ISwitchFragment aSwitch) {
            return "visitSwitch";
        }

        @Override
        public String visitFor(@Nonnull final IForFragment loop) {
            return "visitFor";
        }

        @Override
        public String visitResolvedFor(@Nonnull final IResolvedForFragment loop) {
            return "visitResolvedFor";
        }

        @Override
        public String visitConsume(@Nonnull final IConsumeFragment consume) {
            return "visitConsume";
        }

        @Override
        public String visitResolvedConsume(@Nonnull final IResolvedConsumeFragment consume) {
            return "visitResolvedConsume";
        }

        @Override
        public String visitReturn(@Nonnull final IReturnFragment aReturn) {
            return "visitReturn";
        }

        @Override
        public String visitYield(@Nonnull final IYieldFragment aYield) {
            return "visitYield";
        }

        @Override
        public String visitYieldBreak(@Nonnull final IYieldBreakFragment yieldBreak) {
            return "visitYieldBreak";
        }

        @Override
        public String visitContinue(@Nonnull final IContinueFragment aContinue) {
            return "visitContinue";
        }

        @Override
        public String visitDeclaration(@Nonnull final IStatementFragment declaration) {
            return "visitDeclaration";
        }
    };

    /**
     * A visitor that gives the name of the method that a fragment calls.
     */
    private static final IExpressionVisitor<String> NAMING_EXPRESSION_VISITOR = new IExpressionVisitor<>() {
        @Override
        public String visitLiteral(@Nonnull final ILiteralFragment literal) {
            return "visitLiteral";
        }

        @Override
        public String visitVariableReference(@Nonnull final IVariableReferenceFragment reference) {
            return "visitVariableReference";
        }

        @Override
        public String visitResolvedLocalReference(@Nonnull final IResolvedLocalReferenceFragment reference) {
            return "visitResolvedLocalReference";
        }

        @Override
        public String visitResolvedCaptureReference(@Nonnull final IResolvedCaptureReferenceFragment reference) {
            return "visitResolvedCaptureReference";
        }

        @Override
        public String visitFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
            return "visitFunctionReference";
        }

        @Override
        public String visitFunctionCall(@Nonnull final IFunctionCallFragment call) {
            return "visitFunctionCall";
        }

        @Override
        public String visitFieldAccess(@Nonnull final IFieldAccessFragment access) {
            return "visitFieldAccess";
        }

        @Override
        public String visitNullableFieldAccess(@Nonnull final INullableFieldAccessFragment access) {
            return "visitNullableFieldAccess";
        }

        @Override
        public String visitSubscript(@Nonnull final ISubscriptFragment subscript) {
            return "visitSubscript";
        }

        @Override
        public String visitRecordConstructor(@Nonnull final IRecordConstructorFragment constructor) {
            return "visitRecordConstructor";
        }

        @Override
        public String visitRecordConcatenation(@Nonnull final IRecordConcatenationFragment concatenation) {
            return "visitRecordConcatenation";
        }

        @Override
        public String visitArrayConstructor(@Nonnull final IArrayConstructorFragment constructor) {
            return "visitArrayConstructor";
        }

        @Override
        public String visitMetaConstructor(@Nonnull final IMetaConstructorFragment constructor) {
            return "visitMetaConstructor";
        }

        @Override
        public String visitTagConstructor(@Nonnull final ITagConstructorFragment constructor) {
            return "visitTagConstructor";
        }

        @Override
        public String visitTagsConstructor(@Nonnull final ITagsConstructorFragment constructor) {
            return "visitTagsConstructor";
        }

        @Override
        public String visitUnionConstructor(@Nonnull final IUnionConstructorFragment constructor) {
            return "visitUnionConstructor";
        }

        @Override
        public String visitNarrowing(@Nonnull final INarrowingFragment narrowing) {
            return "visitNarrowing";
        }

        @Override
        public String visitNullable(@Nonnull final INullableFragment nullable) {
            return "visitNullable";
        }

        @Override
        public String visitClosure(@Nonnull final IClosureFragment closure) {
            return "visitClosure";
        }

        @Override
        public String visitResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
            return "visitResolvedClosure";
        }

        @Override
        public String visitStreamBlock(@Nonnull final IStreamBlockFragment streamBlock) {
            return "visitStreamBlock";
        }

        @Override
        public String visitResolvedStreamBlock(@Nonnull final IResolvedStreamBlockFragment streamBlock) {
            return "visitResolvedStreamBlock";
        }
    };


    /**
     * Returns one fragment of every kind, a copy of it, and its hash code. The hash codes were computed from the rule
     * that {@link IFragment#hashCode()} states, not from the implementation. They are the same in every run of every
     * JVM, so a failure means that the rule or its implementation changed.
     */
    @Nonnull
    static Stream<Arguments> fragmentsWithHashCodes() {
        return Stream.of(
                pinned(IFragmentTest::intType, 1947197752),
                pinned(() -> stringType().withNullability(true), 62201168),
                pinned(() -> typeParameter("T"), 888085123),
                pinned(() -> IRecordType.Field.of(bigintType(), "id", 1), -215616676),
                pinned(() -> new IRecordType(true, ImmutableList.of(IRecordType.Field.of(bigintType(), "id", 1),
                        IRecordType.Field.unnamedOf(stringType().withNullability(true)))), -1114434836),
                pinned(() -> new IArrayType(true, intType().withNullability(true)), 635429635),
                pinned(() -> new IVectorType(false, IPrimitiveType.Kind.HALF, 3), 1759803887),
                pinned(() -> new IEnumType.Value("RED", 0), 312227096),
                pinned(() -> new IEnumType(false,
                        ImmutableList.of(new IEnumType.Value("RED", 0), new IEnumType.Value("GREEN", 1))), -290165389),
                pinned(() -> new IFunctionType(false, ImmutableList.of(intType(), typeParameter("T")),
                        typeParameter("T").withNullability(true)), -2116708027),
                pinned(() -> new IStreamType(intType()), -943587233),
                pinned(() -> IUnionType.regular(false, ImmutableList.of(intType(), booleanType())), 683458924),
                pinned(() -> IUnionType.regular(true, ImmutableList.of(booleanType(), intType())), 683280178),
                pinned(() -> IUnionType.tagged(false, abEnum(), ImmutableList.of(
                        new IUnionType.Member(new IEnumType.Value("A", 0), intType()),
                        new IUnionType.Member(new IEnumType.Value("B", 1), intType()))), 196046361),
                pinned(() -> new ITagType(IUnionType.regular(false, ImmutableList.of(intType(), booleanType())),
                        intType()), 2001809835),
                pinned(() -> new ITagsType(IUnionType.regular(false, ImmutableList.of(intType(), booleanType())),
                        IUnionType.regular(false, ImmutableList.of(intType()))), -287060895),
                pinned(() -> new IMetaType(intType()), 1355812644),
                pinned(() -> new IFunctionDefinitionFragment.Parameter("x", typeParameter("T")), -1553751008),
                pinned(() -> new IFunctionDefinitionFragment.Parameter(null, "x", intType()), -494753699),
                pinned(IFragmentTest::emptyBlock, -1386164011),
                pinned(IFragmentTest::identityFunction, -198558639),
                pinned(() -> new IProgramFragment(ImmutableList.of(identityFunction())), -1199640019),
                pinned(() -> new IFunctionDeclarationFragment("lookup", ImmutableList.of(),
                        ImmutableList.of(new IFunctionDefinitionFragment.Parameter("key", bigintType())),
                        stringType().withNullability(true)), -1769147405),
                pinned(() -> new IFunctionDeclarationFragment("scan", ImmutableList.of(),
                        ImmutableList.of(new IFunctionDefinitionFragment.Parameter("range",
                                new IExternType(rangeDeclaration(), false))),
                        intType(), ImmutableList.of(), abcPackage()), -32646643),
                pinned(IFragmentTest::overloadedIdentity, 361779897),
                pinned(IFragmentTest::intVariant, 195386722),
                pinned(() -> new IFunctionDeclarationFragment("id", ImmutableList.of(),
                        ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", intType())), intType(),
                        ImmutableList.of(), null, intVariant()), -1838706664),
                pinned(IFragmentTest::intVariantDefinition, 1618081049),
                pinned(() -> new IAnnotationFragment.Argument(null, "com.apple.foundationdb.record.ir"), 1230968439),
                pinned(() -> new IAnnotationFragment.Argument("class", "com.apple.foundationdb.record.TupleRange"),
                        1319917643),
                pinned(IFragmentTest::javaPackageAnnotation, 1583677570),
                pinned(IFragmentTest::abcPackage, -1125827212),
                pinned(() -> new IPackageStatementFragment(ImmutableList.of("com", "apple", "abc"), ImmutableList.of()),
                        -561780659),
                pinned(IFragmentTest::rangeDeclaration, -72326121),
                pinned(() -> new IExternType(rangeDeclaration(), true), 448795953),
                pinned(() -> new IClosureFragment.Parameter("x", intType()), 1044350755),
                pinned(() -> new IClosureFragment.Parameter("y", bigintType()), 926581826),
                pinned(() -> new IClosureFragment(ImmutableList.of(new IClosureFragment.Parameter("x", intType()),
                        new IClosureFragment.Parameter("y", bigintType())), voidType(), emptyBlock()), 1543548840),
                pinned(IFragmentTest::literal42, 1198197660),
                pinned(() -> new ILiteralFragment(42L, bigintType()), 1080428700),
                // the hash code of a half is its 16-bit pattern, 0x3E00 for 1.5
                pinned(() -> new ILiteralFragment(Half.valueOf(1.5f),
                        new IPrimitiveType(IPrimitiveType.Kind.HALF, false)), 1294493890),
                pinned(() -> new ILiteralFragment(null, stringType().withNullability(true)), -686800226),
                pinned(() -> new IVariableReferenceFragment("x", intType()), -73490170),
                pinned(IFragmentTest::identityReference, 1678323021),
                pinned(() -> new IFunctionCallFragment(identityReference(), ImmutableList.of(literal42())),
                        -1010841453),
                pinned(() -> new ILetFragment("x", literal42()), -405760496),
                pinned(() -> new IFieldAccessFragment(new IVariableReferenceFragment("r", recordOfIdAndString()), 1),
                        -2146132560),
                pinned(() -> IRecordConstructorFragment.Field.of(literal42(), "id"), 811497725),
                pinned(() -> IRecordConstructorFragment.Field.of(literal42(), "id", 1), 811497726),
                pinned(IFragmentTest::recordConstructor, -272755463),
                pinned(() -> new IRecordConstructorFragment(false, ImmutableList.of()), -1464006122),
                pinned(() -> IRecordConcatenationFragment.Part.field(literal42(), Optional.of("n")), 1427394860),
                pinned(IFragmentTest::recordConcatenation, 1496519302),
                pinned(() -> new IMetaConstructorFragment(intType()), 1892578938),
                pinned(() -> new ITagConstructorFragment(intOrBooleanTag(), null), 1930483592),
                pinned(() -> new ITagConstructorFragment(new ITagType(abUnion(), intType()),
                        new IEnumType.Value("A", 0)), 156704182),
                pinned(() -> new ITagsConstructorFragment(new ITagsType(abUnion(), IUnionType.tagged(false, abEnum(),
                        ImmutableList.of(new IUnionType.Member(new IEnumType.Value("B", 1), booleanType())))),
                        ImmutableList.of(new IEnumType.Value("B", 1))), -2068744727),
                pinned(() -> new IUnionConstructorFragment(new ITagConstructorFragment(intOrBooleanTag(), null),
                        literal42()), -1290404),
                pinned(() -> new INarrowingFragment(new IVariableReferenceFragment("u",
                        IUnionType.regular(false, ImmutableList.of(intType(), booleanType()))),
                        new ITagConstructorFragment(intOrBooleanTag(), null)), 1609402001),
                pinned(() -> new INullableFragment(literal42()), -1172091192),
                pinned(() -> new INullableFragment(new IVariableReferenceFragment("x", intType())), 1851188274),
                pinned(() -> new IYieldFragment(literal42()), 467444080),
                pinned(() -> new IStreamBlockFragment(intType(),
                        new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42())))), 1105828874),
                pinned(() -> new IYieldBreakFragment(null), -2130007403),
                pinned(() -> new IReturnFragment(null), 1098476689),
                pinned(() -> new IReturnFragment(literal42()), -1998292947),
                pinned(() -> new IYieldBreakFragment(new IVariableReferenceFragment("reason", stopReasonType())),
                        -558334027),
                pinned(IFragmentTest::stopReasonType, -1783468642),
                pinned(() -> new ITypeAliasFragment("id", bigintType()), 1588006010),
                pinned(() -> new IIfFragment(new IVariableReferenceFragment("c", booleanType()), emptyBlock(), null),
                        -1255283727),
                pinned(() -> new IForFragment("x",
                        new IVariableReferenceFragment("xs", new IArrayType(false, intType())), emptyBlock()),
                        1651197367),
                pinned(() -> new IConsumeFragment.Case("x", emptyBlock()), -1344930928),
                pinned(() -> new IConsumeFragment.Case(null, emptyBlock()), -1344934648),
                pinned(() -> new IConsumeFragment(new IVariableReferenceFragment("s", new IStreamType(intType())),
                        new IConsumeFragment.Case("x", emptyBlock()), null, stoppedCase()), 1470978896),
                pinned(() -> new IContinueFragment(literal42()), 794785686),
                pinned(() -> new IVarFragment("x", intType(), literal42()), 609074902),
                pinned(() -> new IResolvedVarFragment(intType(), literal42()), 1364743426),
                pinned(() -> new IAssignmentFragment("x", intType(), literal42()), -1482489801),
                pinned(() -> new IResolvedAssignmentFragment(new IResolvedLocalReferenceFragment(intType(), 1, 0),
                        literal42()), -828978937),
                pinned(() -> new IWhileFragment(new ILiteralFragment(true, booleanType()),
                        new ICheckedBlockFragment(ImmutableList.of(new IBreakFragment()))), 472965764),
                pinned(IBreakFragment::new, 94001407),
                pinned(() -> new IBlockStatementFragment(emptyBlock()), -492633478),
                pinned(IContinueLoopFragment::new, -1936106883),
                pinned(() -> new IConsumeFragment.State("n", literal42()), 23481722),
                pinned(() -> new IConsumeFragment(new IVariableReferenceFragment("s", new IStreamType(intType())),
                        new IConsumeFragment.State("n", literal42()), new IConsumeFragment.Case("x",
                                new ICheckedBlockFragment(ImmutableList.of(new IContinueFragment(literal42())))), null,
                        stoppedCase()), -398390312),
                pinned(() -> new IIfLetFragment("y", nullableX(), emptyBlock(), null), -729424663),
                pinned(() -> new IIfLetFragment("y", nullableX(), emptyBlock(), emptyBlock()), -2115588674),
                pinned(() -> new INullableFieldAccessFragment(new IVariableReferenceFragment("r",
                        recordOfIdAndString().withNullability(true)), 0), 1415299528),
                pinned(() -> new ISubscriptFragment(new IVariableReferenceFragment("xs",
                        new IArrayType(false, intType())), new ILiteralFragment(0, intType())), 2050755458),
                pinned(() -> new ISwitchFragment.Case(ImmutableList.of(new IEnumType.Value("RED", 0)), emptyBlock()),
                        1057297529),
                pinned(IFragmentTest::colorSwitch, -1550038976),
                pinned(() -> new ILiteralFragment(new IEnumType.Value("RED", 0), colorType()), 49938601),
                pinned(IFragmentTest::scanModule, 709698149),
                pinned(() -> new IModuleFragment("scan", ImmutableList.of(), null), 1835525361),
                pinned(() -> new IModuleFragment("scan", ImmutableList.of(new IAnnotationFragment("java",
                        ImmutableList.of(new IAnnotationFragment.Argument("class",
                                "com.apple.foundationdb.record.ir.Scans")))), abcPackage()), -1841128523),
                pinned(IFragmentTest::rangeOfScan, -439217912),
                pinned(() -> new ITypeAliasFragment("key", intType(), scanModule()), 1752292387),
                pinned(IFragmentTest::countOfScan, 1981950321),
                pinned(() -> new IModuleBlockFragment(scanModule(), ImmutableList.of(rangeOfScan(), countOfScan())),
                        -1762867363),
                pinned(() -> new IModuleBlockFragment(scanModule(), ImmutableList.of()), 1281002036),
                pinned(IFragmentTest::overloadedIdentityOfScan, 1071478046),
                pinned(IFragmentTest::intVariantOfScan, 1447900323),
                pinned(() -> new IOverloadedFunctionBlockFragment(overloadedIdentityOfScan(),
                        ImmutableList.of(intVariantOfScan())), 1887433775),
                pinned(() -> new IImportFragment(scanModule(), "range", false, null), 1622863111),
                pinned(() -> new IImportFragment(scanModule(), null, true, null), 644877904),
                pinned(() -> new IImportFragment(scanModule(), null, false, "s"), 644878205),
                pinned(() -> new IImportFragment(scanModule(), "range", false, "interval"), -2101685812),
                pinned(() -> new IArrayConstructorFragment(new IArrayType(false, intType()),
                        ImmutableList.of(literal42())), 73591978),
                pinned(() -> new IArrayConstructorFragment(new IArrayType(true, stringType()), ImmutableList.of()),
                        570036748),
                // resolution: references with an address, blocks and programs with their numbers of slots, closures
                // and stream blocks with their captures, and statements without the names of their variables
                pinned(() -> new IResolvedLocalReferenceFragment(intType(), 1, 2), -630875580),
                pinned(() -> new IResolvedCaptureReferenceFragment(intType(), 0), 1199246552),
                pinned(() -> new IResolvedBlockFragment(ImmutableList.of(), 2), -286840411),
                pinned(() -> new IResolvedLetFragment(literal42()), 330995208),
                pinned(() -> new IResolvedProgramFragment(
                        ImmutableList.of(new IResolvedLetFragment(literal42())), 1), -972064139),
                pinned(() -> new IResolvedClosureFragment(ImmutableList.of(intType(), bigintType()), voidType(),
                        new IResolvedBlockFragment(ImmutableList.of(), 2),
                        ImmutableList.of(new IResolvedLocalReferenceFragment(intType(), 0, 0))), 1981412993),
                pinned(() -> new IResolvedStreamBlockFragment(intType(),
                        new IResolvedBlockFragment(ImmutableList.of(new IYieldFragment(literal42())), 0),
                        ImmutableList.of(new IResolvedCaptureReferenceFragment(intType(), 0))), 96592595),
                pinned(() -> new IResolvedForFragment(new IResolvedLocalReferenceFragment(
                        new IArrayType(false, intType()), 0, 0), new IResolvedBlockFragment(ImmutableList.of(), 1)),
                        -1716344266),
                pinned(() -> new IResolvedIfLetFragment(new IResolvedLocalReferenceFragment(
                        intType().withNullability(true), 0, 0), new IResolvedBlockFragment(ImmutableList.of(), 1),
                        null), -269176582),
                pinned(() -> new IResolvedIfLetFragment(new IResolvedLocalReferenceFragment(
                        intType().withNullability(true), 0, 0), new IResolvedBlockFragment(ImmutableList.of(), 1),
                        new IResolvedBlockFragment(ImmutableList.of(), 0)), -556016995),
                pinned(IFragmentTest::resolvedConsume, -500138877),
                pinned(IFragmentTest::resolvedConsumeWithState, -1160283372),
                pinned(() -> new IConsumeFragment(new IVariableReferenceFragment("s", new IStreamType(intType())),
                        null, new IConsumeFragment.Case("x", emptyBlock()), null, stoppedCase(), true), 1221736244),
                pinned(() -> {
                    final IResolvedConsumeFragment consume = resolvedConsume();
                    return new IResolvedConsumeFragment(consume.stream(), null, consume.valueCase(), null,
                            consume.stoppedCase(), true);
                }, 1059157279),
                pinned(() -> new ITypeAliasFragment("row", intType()), 1049354873),
                pinned(() -> new ITypeAliasFragment("list", ImmutableList.of(new IGenericType("T", false)),
                        new IArrayType(false, new IGenericType("T", false)), null), -1519759256),
                // a variable, a state, and a record of the type of their values keep the hash codes of the fragments
                // above; with a supertype of the type of their values, the type is a part of the hash code
                pinned(() -> new ILetFragment("x", intType(), literal42()), -405760496),
                pinned(() -> new ILetFragment("x", intType().withNullability(true), literal42()), -1046276938),
                pinned(() -> new IConsumeFragment.State("n", intType(), literal42()), 23481722),
                pinned(() -> new IConsumeFragment.State("n", intType().withNullability(true), literal42()),
                        -624670068),
                pinned(() -> new IRecordConstructorFragment(recordConstructor().type(), recordConstructor().fields()),
                        -272755463),
                pinned(() -> new IRecordConstructorFragment(recordOfNullableId(),
                        ImmutableList.of(IRecordConstructorFragment.Field.of(literal42(), "id"))), -552231745),
                pinned(() -> withStateType(resolvedConsumeWithState(), intType()), -1160283372),
                pinned(() -> withStateType(resolvedConsumeWithState(), intType().withNullability(true)),
                        -1669329608),
                pinned(IFragmentTest::memberIdentity, -264040286),
                pinned(() -> memberIdentity().instance(ImmutableList.of(intType())), 1683157496),
                pinned(IFragmentTest::memberReference, -92723136),
                pinned(IFragmentTest::programWithDefinitions, -1352039650),
                // a template is a value: two templates with equal parts are equal
                pinned(IFragmentTest::sameTemplate, 1763135974));
    }

    @ParameterizedTest
    @MethodSource("fragmentsWithHashCodes")
    void equalsAndHashCodeCopiesAreEqualWithPinnedHashCode(@Nonnull final IFragment fragment,
                                                           @Nonnull final IFragment copy,
                                                           final int expectedHashCode) {
        assertThat(copy).isNotSameAs(fragment).isEqualTo(fragment);
        assertThat(fragment).isEqualTo(copy);
        assertThat(fragment.hashCode()).isEqualTo(expectedHashCode);
        assertThat(copy.hashCode()).isEqualTo(expectedHashCode);
    }

    @ParameterizedTest
    @MethodSource("fragmentsWithHashCodes")
    void acceptCallsVisitMethodOfItsKind(@Nonnull final IFragment fragment, @Nonnull final IFragment copy,
                                         final int expectedHashCode) {
        // a kind that the map does not know fails, since the expected method is then null
        if (fragment instanceof IExpressionFragment expression) {
            assertThat(expression.accept(NAMING_EXPRESSION_VISITOR)).isEqualTo(VISIT_METHODS.get(fragment.getClass()));
            // as a statement, every expression calls the same method
            assertThat(expression.accept(NAMING_STATEMENT_VISITOR)).isEqualTo("visitExpression");
        } else if (fragment instanceof IStatementFragment statement) {
            assertThat(statement.accept(NAMING_STATEMENT_VISITOR)).isEqualTo(VISIT_METHODS.get(fragment.getClass()));
        }
    }

    @Test
    void loopFragmentsCheckTheirParts() {
        final ICheckedBlockFragment continueWithValue =
                new ICheckedBlockFragment(ImmutableList.of(new IContinueFragment(literal42())));
        // a continue with a value gives the next state of a consume, and a while loop has no state
        assertThatThrownBy(() -> new IWhileFragment(new ILiteralFragment(true, booleanType()), continueWithValue))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a continue with a value gives the next state of a consume, so it cannot be in a for loop "
                        + "or a while loop");
        assertThatThrownBy(() -> new IWhileFragment(literal42(),
                new ICheckedBlockFragment(ImmutableList.of(new IBreakFragment()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the condition of a while loop must be a boolean");
        // a break and a continue without a value need a loop around them, also in the blocks of an if
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of(new IIfFragment(
                new ILiteralFragment(true, booleanType()),
                new ICheckedBlockFragment(ImmutableList.of(new IContinueLoopFragment())), null))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a break or a continue without a value must be in a while loop, a for loop, or the value "
                        + "case of a consume");
        // a break and a continue do not complete normally, so no statement can follow them
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IBreakFragment())).completesNormally()).isFalse();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IContinueLoopFragment())).completesNormally())
                .isFalse();
        // the type of a var has no function type in it, since a continuation holds the value of the var
        final IFunctionType function = new IFunctionType(false, ImmutableList.of(intType()), intType());
        assertThatThrownBy(() -> new IVarFragment("f", new IArrayType(false, function),
                new IVariableReferenceFragment("fs", new IArrayType(false, function))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(IVarFragment.VAR_TYPE);
    }

    @Nonnull
    static Stream<Arguments> fragmentsDifferingInOnePart() {
        final IType intType = intType();
        final IType bigintType = bigintType();
        final IGenericType t = typeParameter("T");
        final IBlockFragment emptyBlock = emptyBlock();
        final IBlockFragment nonEmptyBlock = new ICheckedBlockFragment(ImmutableList.of(identityFunction()));
        final IResolvedBlockFragment emptyResolvedBlock = new IResolvedBlockFragment(ImmutableList.of(), 0);
        final IRecordType.Field a = IRecordType.Field.of(intType, "a");
        final IRecordType.Field b = IRecordType.Field.of(bigintType, "b");
        final IVectorType vector = new IVectorType(false, IPrimitiveType.Kind.FLOAT, 3);
        final IEnumType.Value red = new IEnumType.Value("RED", 0);
        final IEnumType.Value green = new IEnumType.Value("GREEN", 1);
        final IFunctionType function = new IFunctionType(false, ImmutableList.of(intType), bigintType);
        final IFunctionDefinitionFragment id = identityFunction();
        final IFunctionDefinitionFragment.Parameter x = new IFunctionDefinitionFragment.Parameter("x", t);
        final IFunctionDeclarationFragment declaration = new IFunctionDeclarationFragment("lookup", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("key", bigintType)), intType);
        final IClosureFragment.Parameter closureX = new IClosureFragment.Parameter("x", intType);
        final IClosureFragment closure = new IClosureFragment(ImmutableList.of(closureX), intType,
                new ICheckedBlockFragment(ImmutableList.of(new IVariableReferenceFragment("x", intType))));
        final IResolvedClosureFragment resolvedClosure = new IResolvedClosureFragment(ImmutableList.of(intType),
                intType, new IResolvedBlockFragment(ImmutableList.of(new IResolvedLocalReferenceFragment(intType, 0,
                        0)), 1), ImmutableList.of());
        final ILiteralFragment literal = literal42();
        final IFunctionType intToInt = new IFunctionType(false, ImmutableList.of(intType), intType);
        final IFunctionReferenceFragment reference = identityReference();
        final IOverloadedFunctionFragment overloadedId = overloadedIdentity();
        final IFunctionCallFragment call = new IFunctionCallFragment(reference, ImmutableList.of(literal));
        final IAnnotationFragment.Argument packageArgument =
                new IAnnotationFragment.Argument(null, "com.apple.foundationdb.record.ir");
        final IAnnotationFragment annotation = javaPackageAnnotation();
        final IPackageStatementFragment abc = abcPackage();
        final ITypeDeclarationFragment range = rangeDeclaration();
        final IExternType rangeType = new IExternType(range, false);
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", booleanType());
        final IIfFragment anIf = new IIfFragment(c, emptyBlock, null);
        final IVariableReferenceFragment xs = new IVariableReferenceFragment("xs", new IArrayType(false, intType));
        final IForFragment aFor = new IForFragment("x", xs, emptyBlock);
        final IVariableReferenceFragment s = new IVariableReferenceFragment("s", new IStreamType(intType));
        final IConsumeFragment.Case valueCase = new IConsumeFragment.Case("x", emptyBlock);
        final IConsumeFragment.Case stoppedCase = stoppedCase();
        final IConsumeFragment aConsume = new IConsumeFragment(s, valueCase, null, stoppedCase);
        final IConsumeFragment.Case breakingCase = new IConsumeFragment.Case("x",
                new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null))));
        final IIfLetFragment anIfLet = new IIfLetFragment("y", nullableX(), emptyBlock, null);
        final IResolvedForFragment resolvedFor = new IResolvedForFragment(
                new IResolvedLocalReferenceFragment(xs.type(), 0, 0), new IResolvedBlockFragment(ImmutableList.of(), 1));
        final IResolvedIfLetFragment resolvedIfLet = new IResolvedIfLetFragment(
                new IResolvedLocalReferenceFragment(nullableX().type(), 0, 0),
                new IResolvedBlockFragment(ImmutableList.of(), 1), null);
        final IResolvedConsumeFragment resolvedConsume = resolvedConsume();
        final IResolvedBlockFragment resolvedBreakingCase =
                new IResolvedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null)), 2);
        final IVariableReferenceFragment r = new IVariableReferenceFragment("r", recordOfIdAndString());
        final IRecordConstructorFragment aRecord = recordConstructor();
        final IRecordConstructorFragment.Field idField = IRecordConstructorFragment.Field.of(literal, "id");
        final IOverloadedFunctionFragment overloaded = overloadedIdentity();
        final IOverloadedFunctionFragment.Variant variant = intVariant();
        final IFunctionDefinitionFragment variantDefinition = intVariantDefinition();
        final IModuleFragment module = scanModule();
        return Stream.of(
                // primitive types: the kind, the nullability
                Arguments.of(intType, bigintType),
                Arguments.of(intType, intType.withNullability(true)),
                // record types: the nullability, the fields and their order
                Arguments.of(new IRecordType(false, ImmutableList.of(a)), new IRecordType(true, ImmutableList.of(a))),
                Arguments.of(new IRecordType(false, ImmutableList.of(a, b)),
                        new IRecordType(false, ImmutableList.of(b, a))),
                Arguments.of(new IRecordType(false, ImmutableList.of(a)),
                        new IRecordType(false, ImmutableList.of(a, b))),
                // fields: the type, the name, the number
                Arguments.of(a, IRecordType.Field.of(bigintType, "a")),
                Arguments.of(a, IRecordType.Field.of(intType, "b")),
                Arguments.of(a, IRecordType.Field.unnamedOf(intType)),
                Arguments.of(a, IRecordType.Field.of(intType, "a", 1)),
                Arguments.of(IRecordType.Field.of(intType, "a", 1), IRecordType.Field.of(intType, "a", 2)),
                // array types: the nullability, the element type
                Arguments.of(new IArrayType(false, intType), new IArrayType(true, intType)),
                Arguments.of(new IArrayType(false, intType), new IArrayType(false, bigintType)),
                // vector types: the nullability, the element type, the dimensions
                Arguments.of(vector, vector.withNullability(true)),
                Arguments.of(vector, new IVectorType(false, IPrimitiveType.Kind.DOUBLE, 3)),
                Arguments.of(vector, new IVectorType(false, IPrimitiveType.Kind.FLOAT, 4)),
                // enum types: the nullability, the values and their order
                Arguments.of(new IEnumType(false, ImmutableList.of(red, green)),
                        new IEnumType(true, ImmutableList.of(red, green))),
                Arguments.of(new IEnumType(false, ImmutableList.of(red, green)),
                        new IEnumType(false, ImmutableList.of(green, red))),
                // enum values: the name, the number
                Arguments.of(red, new IEnumType.Value("GREEN", 0)),
                Arguments.of(red, new IEnumType.Value("RED", 1)),
                // function types: the nullability, the parameter types, the result type
                Arguments.of(function, function.withNullability(true)),
                Arguments.of(function, new IFunctionType(false, ImmutableList.of(bigintType), bigintType)),
                Arguments.of(function, new IFunctionType(false, ImmutableList.of(intType), intType)),
                // stream types: the element type
                Arguments.of(new IStreamType(intType), new IStreamType(bigintType)),
                // meta types: the type that the token stands for
                Arguments.of(new IMetaType(intType), new IMetaType(bigintType)),
                // meta constructors: the type argument
                Arguments.of(new IMetaConstructorFragment(intType), new IMetaConstructorFragment(bigintType)),
                // nullable conversions: the expression
                Arguments.of(new INullableFragment(new ILiteralFragment(42, intType)),
                        new INullableFragment(new ILiteralFragment(42L, bigintType))),
                // generic types: the name, the nullability
                Arguments.of(t, typeParameter("U")),
                Arguments.of(t, t.withNullability(true)),
                // blocks and programs: the statements, and the number of slots of the resolved kinds; a resolved
                // block or program differs from a checked one with the same statements
                Arguments.of(emptyBlock, nonEmptyBlock),
                Arguments.of(emptyResolvedBlock, new IResolvedBlockFragment(nonEmptyBlock.statements(), 0)),
                Arguments.of(emptyResolvedBlock, new IResolvedBlockFragment(ImmutableList.of(), 1)),
                Arguments.of(emptyBlock, emptyResolvedBlock),
                Arguments.of(new IProgramFragment(ImmutableList.of()),
                        new IProgramFragment(nonEmptyBlock.statements())),
                Arguments.of(new IResolvedProgramFragment(ImmutableList.of(), 0),
                        new IResolvedProgramFragment(nonEmptyBlock.statements(), 0)),
                Arguments.of(new IResolvedProgramFragment(ImmutableList.of(), 0),
                        new IResolvedProgramFragment(ImmutableList.of(), 1)),
                Arguments.of(new IProgramFragment(ImmutableList.of()), new IResolvedProgramFragment(ImmutableList.of(),
                        0)),
                Arguments.of(emptyResolvedBlock, new IResolvedProgramFragment(ImmutableList.of(), 0)),
                // function definitions: the name, the type parameters, the parameters, the result type, the body, the
                // annotations
                Arguments.of(id, new IFunctionDefinitionFragment("f", id.typeParameters(), id.parameters(),
                        id.resultType(), id.body())),
                Arguments.of(id, new IFunctionDefinitionFragment("id", ImmutableList.of(t, typeParameter("U")),
                        id.parameters(), id.resultType(), id.body())),
                Arguments.of(id, new IFunctionDefinitionFragment("id", id.typeParameters(), ImmutableList.of(),
                        id.resultType(), id.body())),
                Arguments.of(id, new IFunctionDefinitionFragment("id", id.typeParameters(), id.parameters(),
                        id.resultType().withNullability(true), id.body())),
                Arguments.of(id, new IFunctionDefinitionFragment("id", id.typeParameters(), id.parameters(),
                        id.resultType(),
                        new ICheckedBlockFragment(ImmutableList.of(new IReturnFragment(
                                new IVariableReferenceFragment("y", t)))))),
                Arguments.of(id, new IFunctionDefinitionFragment("id", id.typeParameters(), id.parameters(),
                        id.resultType(), id.body(), ImmutableList.of(annotation))),
                // parameters of function definitions: the label, the name, the type
                Arguments.of(x, new IFunctionDefinitionFragment.Parameter("to", "x", t)),
                Arguments.of(x, new IFunctionDefinitionFragment.Parameter(null, "x", t)),
                Arguments.of(x, new IFunctionDefinitionFragment.Parameter("x", "y", t)),
                Arguments.of(x, new IFunctionDefinitionFragment.Parameter("x", intType)),
                // function declarations: the name, the type parameters, the parameters, the result type, the
                // annotations, the package
                Arguments.of(declaration, new IFunctionDeclarationFragment("find", declaration.typeParameters(),
                        declaration.parameters(), declaration.resultType())),
                Arguments.of(declaration, new IFunctionDeclarationFragment("lookup", ImmutableList.of(t),
                        declaration.parameters(), declaration.resultType())),
                Arguments.of(declaration, new IFunctionDeclarationFragment("lookup", declaration.typeParameters(),
                        ImmutableList.of(), declaration.resultType())),
                Arguments.of(declaration, new IFunctionDeclarationFragment("lookup", declaration.typeParameters(),
                        declaration.parameters(), voidType())),
                Arguments.of(declaration, new IFunctionDeclarationFragment("lookup", declaration.typeParameters(),
                        declaration.parameters(), declaration.resultType(), ImmutableList.of(annotation), null)),
                Arguments.of(declaration, new IFunctionDeclarationFragment("lookup", declaration.typeParameters(),
                        declaration.parameters(), declaration.resultType(), ImmutableList.of(), abc)),
                // overloaded functions: the name, the type parameters, the parameters, the annotations
                Arguments.of(overloaded, new IOverloadedFunctionFragment("f", overloaded.typeParameters(),
                        overloaded.parameters(), overloaded.annotations())),
                Arguments.of(overloaded, new IOverloadedFunctionFragment("id", ImmutableList.of(t, typeParameter("U")),
                        overloaded.parameters(), overloaded.annotations())),
                Arguments.of(overloaded, new IOverloadedFunctionFragment("id", overloaded.typeParameters(),
                        ImmutableList.of(), overloaded.annotations())),
                Arguments.of(overloaded, new IOverloadedFunctionFragment("id", overloaded.typeParameters(),
                        overloaded.parameters(), ImmutableList.of(annotation))),
                // overloaded functions with their variants: the function, which the variants refer to, and the
                // variants
                Arguments.of(new IOverloadedFunctionBlockFragment(overloaded, ImmutableList.of(variantDefinition)),
                        new IOverloadedFunctionBlockFragment(overloadedIdentityOfScan(),
                                ImmutableList.of(intVariantOfScan()))),
                Arguments.of(new IOverloadedFunctionBlockFragment(overloaded, ImmutableList.of(variantDefinition)),
                        new IOverloadedFunctionBlockFragment(overloaded, ImmutableList.of(variantDefinition,
                                new IFunctionDeclarationFragment("id", ImmutableList.of(),
                                        ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", bigintType)),
                                        bigintType, ImmutableList.of(), null,
                                        new IOverloadedFunctionFragment.Variant(overloaded,
                                                ImmutableList.of(bigintType)))))),
                // variant parts: the overloaded function, the type arguments
                Arguments.of(variant, new IOverloadedFunctionFragment.Variant(new IOverloadedFunctionFragment("id",
                        overloaded.typeParameters(), overloaded.parameters(), ImmutableList.of(annotation)),
                        variant.typeArguments())),
                Arguments.of(variant,
                        new IOverloadedFunctionFragment.Variant(overloaded, ImmutableList.of(bigintType))),
                // a function and the same function as a variant: the variant part
                Arguments.of(variantDefinition, new IFunctionDefinitionFragment("id", ImmutableList.of(),
                        variantDefinition.parameters(), intType, variantDefinition.body())),
                Arguments.of(new IFunctionDeclarationFragment("id", ImmutableList.of(), variantDefinition.parameters(),
                        intType), new IFunctionDeclarationFragment("id", ImmutableList.of(),
                        variantDefinition.parameters(), intType, ImmutableList.of(), null, variant)),
                // annotations: the name, the arguments; arguments: the label, the value
                Arguments.of(annotation, new IAnnotationFragment("swift", annotation.arguments())),
                Arguments.of(annotation, new IAnnotationFragment("java", ImmutableList.of())),
                Arguments.of(packageArgument, new IAnnotationFragment.Argument("package", packageArgument.value())),
                Arguments.of(packageArgument, new IAnnotationFragment.Argument(null, "com.apple.foundationdb")),
                // package statements: the parts of the name, also their number, the annotations
                Arguments.of(abc, new IPackageStatementFragment(ImmutableList.of("def"), abc.annotations())),
                Arguments.of(abc, new IPackageStatementFragment(ImmutableList.of("com", "abc"), abc.annotations())),
                Arguments.of(abc, new IPackageStatementFragment(ImmutableList.of("abc"), ImmutableList.of())),
                // modules: the name, the annotations, the package
                Arguments.of(module,
                        new IModuleFragment("scans", module.annotations(), module.packageStatement())),
                Arguments.of(module,
                        new IModuleFragment("scan", ImmutableList.of(annotation), module.packageStatement())),
                Arguments.of(module, new IModuleFragment("scan", module.annotations(), null)),
                // module blocks: the module, the members
                Arguments.of(new IModuleBlockFragment(module, ImmutableList.of()), new IModuleBlockFragment(
                        new IModuleFragment("scans", ImmutableList.of(), abc), ImmutableList.of())),
                Arguments.of(new IModuleBlockFragment(module, ImmutableList.of()),
                        new IModuleBlockFragment(module, ImmutableList.of(rangeOfScan()))),
                // a declaration as a member of a module and outside of it: the module; so two members of the same
                // name in two modules differ
                Arguments.of(id, new IFunctionDefinitionFragment("id", id.typeParameters(), id.parameters(),
                        id.resultType(), id.body(), id.annotations(), null, module)),
                Arguments.of(declaration, new IFunctionDeclarationFragment("lookup", declaration.typeParameters(),
                        declaration.parameters(), declaration.resultType(), ImmutableList.of(), null, null, module)),
                Arguments.of(overloaded, new IOverloadedFunctionFragment("id", overloaded.typeParameters(),
                        overloaded.parameters(), overloaded.annotations(), module)),
                Arguments.of(new ITypeDeclarationFragment("range", ImmutableList.of(), abc), rangeOfScan()),
                Arguments.of(rangeOfScan(), new ITypeDeclarationFragment("range", ImmutableList.of(), abc,
                        new IModuleFragment("scans", ImmutableList.of(), abc))),
                Arguments.of(new ITypeAliasFragment("id", bigintType), new ITypeAliasFragment("id", bigintType,
                        module)),
                // array constructors: the type, the elements
                Arguments.of(new IArrayConstructorFragment(new IArrayType(false, intType), ImmutableList.of()),
                        new IArrayConstructorFragment(new IArrayType(true, intType), ImmutableList.of())),
                Arguments.of(new IArrayConstructorFragment(new IArrayType(false, intType), ImmutableList.of(literal)),
                        new IArrayConstructorFragment(new IArrayType(false, intType),
                                ImmutableList.of(new ILiteralFragment(43, intType)))),
                // imports: the module, the member, whether they import every member, the other name
                Arguments.of(new IImportFragment(module, "range", false, null), new IImportFragment(
                        new IModuleFragment("scans", ImmutableList.of(), abc), "range", false, null)),
                Arguments.of(new IImportFragment(module, "range", false, null),
                        new IImportFragment(module, "count", false, null)),
                Arguments.of(new IImportFragment(module, "range", false, null),
                        new IImportFragment(module, null, false, null)),
                Arguments.of(new IImportFragment(module, null, false, null),
                        new IImportFragment(module, null, true, null)),
                Arguments.of(new IImportFragment(module, "range", false, null),
                        new IImportFragment(module, "range", false, "interval")),
                // type declarations: the name, the annotations, the package
                Arguments.of(range,
                        new ITypeDeclarationFragment("interval", range.annotations(), range.packageStatement())),
                Arguments.of(range, new ITypeDeclarationFragment("range", ImmutableList.of(),
                        range.packageStatement())),
                Arguments.of(range, new ITypeDeclarationFragment("range", range.annotations(), null)),
                // extern types: the declaration, the nullability
                Arguments.of(rangeType, new IExternType(new ITypeDeclarationFragment("interval", range.annotations(),
                        range.packageStatement()), false)),
                Arguments.of(rangeType, rangeType.withNullability(true)),
                // type aliases: the name, the type
                Arguments.of(new ITypeAliasFragment("id", bigintType), new ITypeAliasFragment("key", bigintType)),
                Arguments.of(new ITypeAliasFragment("id", bigintType), new ITypeAliasFragment("id", intType)),
                // closures: the parameters, the result type, the body
                Arguments.of(closure, new IClosureFragment(ImmutableList.of(), closure.resultType(), closure.body())),
                Arguments.of(closure, new IClosureFragment(closure.parameters(), voidType(), closure.body())),
                Arguments.of(closure, new IClosureFragment(closure.parameters(), closure.resultType(),
                        new ICheckedBlockFragment(ImmutableList.of(literal42())))),
                // resolved closures: the parameter types, the result type, the body, the captures; a resolved closure
                // differs from a checked one
                Arguments.of(resolvedClosure, new IResolvedClosureFragment(ImmutableList.of(),
                        resolvedClosure.resultType(), resolvedClosure.body(), resolvedClosure.captures())),
                Arguments.of(resolvedClosure, new IResolvedClosureFragment(ImmutableList.of(bigintType),
                        resolvedClosure.resultType(), resolvedClosure.body(), resolvedClosure.captures())),
                Arguments.of(resolvedClosure, new IResolvedClosureFragment(resolvedClosure.parameterTypes(),
                        voidType(), resolvedClosure.body(), resolvedClosure.captures())),
                Arguments.of(resolvedClosure, new IResolvedClosureFragment(resolvedClosure.parameterTypes(),
                        resolvedClosure.resultType(), new IResolvedBlockFragment(resolvedClosure.body().statements(),
                                2), resolvedClosure.captures())),
                Arguments.of(resolvedClosure, new IResolvedClosureFragment(resolvedClosure.parameterTypes(),
                        resolvedClosure.resultType(), resolvedClosure.body(),
                        ImmutableList.of(new IResolvedLocalReferenceFragment(intType, 0, 0)))),
                Arguments.of(new IResolvedClosureFragment(resolvedClosure.parameterTypes(),
                                resolvedClosure.resultType(), resolvedClosure.body(),
                                ImmutableList.of(new IResolvedLocalReferenceFragment(intType, 0, 0))),
                        new IResolvedClosureFragment(resolvedClosure.parameterTypes(), resolvedClosure.resultType(),
                                resolvedClosure.body(),
                                ImmutableList.of(new IResolvedLocalReferenceFragment(intType, 0, 1)))),
                Arguments.of(closure, resolvedClosure),
                // parameters of closures: the name, the type
                Arguments.of(closureX, new IClosureFragment.Parameter("y", intType)),
                Arguments.of(closureX, new IClosureFragment.Parameter("x", bigintType)),
                // literals: the value, the type
                Arguments.of(literal, new ILiteralFragment(43, intType)),
                Arguments.of(literal, new ILiteralFragment(42, intType.withNullability(true))),
                Arguments.of(new ILiteralFragment(null, intType.withNullability(true)),
                        new ILiteralFragment(null, bigintType.withNullability(true))),
                // references to variables: the name, the type
                Arguments.of(new IVariableReferenceFragment("x", intType),
                        new IVariableReferenceFragment("y", intType)),
                Arguments.of(new IVariableReferenceFragment("x", intType),
                        new IVariableReferenceFragment("x", bigintType)),
                // local references: the type, the depth, the slot
                Arguments.of(new IResolvedLocalReferenceFragment(intType, 0, 0),
                        new IResolvedLocalReferenceFragment(bigintType, 0, 0)),
                Arguments.of(new IResolvedLocalReferenceFragment(intType, 0, 0),
                        new IResolvedLocalReferenceFragment(intType, 1, 0)),
                Arguments.of(new IResolvedLocalReferenceFragment(intType, 0, 0),
                        new IResolvedLocalReferenceFragment(intType, 0, 1)),
                // capture references: the type, the index
                Arguments.of(new IResolvedCaptureReferenceFragment(intType, 0),
                        new IResolvedCaptureReferenceFragment(bigintType, 0)),
                Arguments.of(new IResolvedCaptureReferenceFragment(intType, 0),
                        new IResolvedCaptureReferenceFragment(intType, 1)),
                // identities: the module, the name, the type arguments of a template instance; the key of a variant
                Arguments.of(memberIdentity(), IFunctionIdentityFragment.of(member("next", "scans"))),
                Arguments.of(memberIdentity(), IFunctionIdentityFragment.of(member("first", "scan"))),
                Arguments.of(memberIdentity().instance(ImmutableList.of(intType())),
                        memberIdentity().instance(ImmutableList.of(bigintType))),
                Arguments.of(IFunctionIdentityFragment.of(variantOf(overloadedId, intType)),
                        IFunctionIdentityFragment.of(variantOf(overloadedId, bigintType))),
                // templates: the name and the module
                Arguments.of(sameTemplate(), template("other", null)),
                Arguments.of(sameTemplate(), template("same", scanModule())),
                // references by identity: the identity
                Arguments.of(memberReference(), referenceByIdentity(member("first", "scan"))),
                // references by identity: the signature, which a reference by identity has of its own
                Arguments.of(memberReference(), new IFunctionReferenceFragment(memberIdentity(), ImmutableList.of(),
                        ImmutableList.of(new IFunctionDefinitionFragment.Parameter("y", intType())), intType(),
                        ImmutableList.of(), memberDefinition().type())),
                // programs: the table of definitions
                Arguments.of(programWithDefinitions(), new IProgramFragment(programWithDefinitions().statements())),
                // references to functions: the function, the type arguments, the type
                Arguments.of(reference, new IFunctionReferenceFragment(new IFunctionDefinitionFragment("f",
                        id.typeParameters(), id.parameters(), id.resultType(), id.body()), reference.typeArguments(),
                        reference.type())),
                Arguments.of(reference,
                        new IFunctionReferenceFragment(id, ImmutableList.of(bigintType), reference.type())),
                Arguments.of(reference, new IFunctionReferenceFragment(id, reference.typeArguments(),
                        new IFunctionType(false, ImmutableList.of(intType), intType.withNullability(true)))),
                // calls: the callee, the arguments
                Arguments.of(call,
                        new IFunctionCallFragment(new IVariableReferenceFragment("id", intToInt), call.arguments())),
                Arguments.of(call,
                        new IFunctionCallFragment(reference, ImmutableList.of(new ILiteralFragment(43, intType)))),
                // lets: the name, the type of the variable, the expression
                Arguments.of(new ILetFragment("x", literal), new ILetFragment("y", literal)),
                Arguments.of(new ILetFragment("x", literal),
                        new ILetFragment("x", intType.withNullability(true), literal)),
                Arguments.of(new ILetFragment("x", literal), new ILetFragment("x", call)),
                // resolved lets: the expression; a resolved let differs from a checked one
                Arguments.of(new IResolvedLetFragment(literal), new IResolvedLetFragment(call)),
                Arguments.of(new ILetFragment("x", literal), new IResolvedLetFragment(literal)),
                // field accesses: the record, the ordinal
                Arguments.of(new IFieldAccessFragment(r, 1),
                        new IFieldAccessFragment(new IVariableReferenceFragment("q", r.type()), 1)),
                Arguments.of(new IFieldAccessFragment(r, 1), new IFieldAccessFragment(r, 0)),
                // record constructors: the nullability, the stated type, the fields; their fields: the value, the
                // name, the number
                Arguments.of(aRecord, new IRecordConstructorFragment(false, aRecord.fields())),
                Arguments.of(new IRecordConstructorFragment(false, ImmutableList.of(idField)),
                        new IRecordConstructorFragment(recordOfNullableId(), ImmutableList.of(idField))),
                Arguments.of(aRecord, new IRecordConstructorFragment(true, aRecord.fields().subList(0, 1))),
                Arguments.of(idField, IRecordConstructorFragment.Field.of(new ILiteralFragment(43, intType), "id")),
                Arguments.of(idField, IRecordConstructorFragment.Field.of(literal, "key")),
                Arguments.of(idField, IRecordConstructorFragment.Field.unnamedOf(literal)),
                Arguments.of(idField, IRecordConstructorFragment.Field.of(literal, "id", 1)),
                // yields: the value
                Arguments.of(new IYieldFragment(literal), new IYieldFragment(new ILiteralFragment(43, intType))),
                // stream blocks: the element type, the block
                Arguments.of(new IStreamBlockFragment(intType, emptyBlock),
                        new IStreamBlockFragment(bigintType, emptyBlock)),
                Arguments.of(new IStreamBlockFragment(intType, emptyBlock), new IStreamBlockFragment(intType,
                        new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal))))),
                // resolved stream blocks: the element type, the block, the captures; a resolved stream block differs
                // from a checked one
                Arguments.of(new IResolvedStreamBlockFragment(intType, emptyResolvedBlock, ImmutableList.of()),
                        new IResolvedStreamBlockFragment(bigintType, emptyResolvedBlock, ImmutableList.of())),
                Arguments.of(new IResolvedStreamBlockFragment(intType, emptyResolvedBlock, ImmutableList.of()),
                        new IResolvedStreamBlockFragment(intType, new IResolvedBlockFragment(
                                ImmutableList.of(new IYieldFragment(literal)), 0), ImmutableList.of())),
                Arguments.of(new IResolvedStreamBlockFragment(intType, emptyResolvedBlock, ImmutableList.of()),
                        new IResolvedStreamBlockFragment(intType, emptyResolvedBlock,
                                ImmutableList.of(new IResolvedCaptureReferenceFragment(intType, 0)))),
                Arguments.of(new IStreamBlockFragment(intType, emptyBlock),
                        new IResolvedStreamBlockFragment(intType, emptyResolvedBlock, ImmutableList.of())),
                // yield breaks: the reason
                Arguments.of(new IYieldBreakFragment(null),
                        new IYieldBreakFragment(new IVariableReferenceFragment("reason", stopReasonType()))),
                // returns: the value
                Arguments.of(new IReturnFragment(null), new IReturnFragment(literal)),
                Arguments.of(new IReturnFragment(literal), new IReturnFragment(new ILiteralFragment(43, intType))),
                // ifs: the condition, the then block, the else block
                Arguments.of(anIf, new IIfFragment(new IVariableReferenceFragment("d", booleanType()), emptyBlock,
                        null)),
                Arguments.of(anIf, new IIfFragment(c, nonEmptyBlock, null)),
                Arguments.of(anIf, new IIfFragment(c, emptyBlock, emptyBlock)),
                // for loops: the variable, the sequence, the body
                Arguments.of(aFor, new IForFragment("y", xs, emptyBlock)),
                Arguments.of(aFor, new IForFragment("x", new IVariableReferenceFragment("ys", xs.type()), emptyBlock)),
                Arguments.of(aFor, new IForFragment("x", xs, nonEmptyBlock)),
                // resolved for loops: the sequence, the body; a resolved for loop differs from a checked one
                Arguments.of(resolvedFor, new IResolvedForFragment(new IResolvedLocalReferenceFragment(xs.type(), 0, 1),
                        resolvedFor.body())),
                Arguments.of(resolvedFor, new IResolvedForFragment(resolvedFor.sequence(),
                        new IResolvedBlockFragment(ImmutableList.of(), 2))),
                Arguments.of(new IForFragment("x", resolvedFor.sequence(), resolvedFor.body()), resolvedFor),
                // consumes: the stream, the value case, the end case, the stopped case; their cases: the binding, the
                // body
                Arguments.of(aConsume, new IConsumeFragment(new IVariableReferenceFragment("t", s.type()), valueCase,
                        null, stoppedCase)),
                Arguments.of(aConsume, new IConsumeFragment(s, new IConsumeFragment.Case("y", emptyBlock), null,
                        stoppedCase)),
                Arguments.of(aConsume, new IConsumeFragment(s, valueCase, new IConsumeFragment.Case(null, emptyBlock),
                        stoppedCase)),
                Arguments.of(aConsume, new IConsumeFragment(s, valueCase, null,
                        new IConsumeFragment.Case("other", stoppedCase.body()))),
                // a guarded consume differs from one without the guard
                Arguments.of(aConsume, new IConsumeFragment(s, null, valueCase, null, stoppedCase, true)),
                Arguments.of(valueCase, new IConsumeFragment.Case("y", emptyBlock)),
                Arguments.of(valueCase, new IConsumeFragment.Case(null, emptyBlock)),
                Arguments.of(valueCase, new IConsumeFragment.Case("x", nonEmptyBlock)),
                // consumes with a state: the state, whose value case breaks on every path in both; their states: the
                // name, the type, the initial value
                Arguments.of(new IConsumeFragment(s, null, breakingCase, null, stoppedCase),
                        new IConsumeFragment(s, new IConsumeFragment.State("n", literal), breakingCase, null,
                                stoppedCase)),
                Arguments.of(new IConsumeFragment.State("n", literal), new IConsumeFragment.State("m", literal)),
                Arguments.of(new IConsumeFragment.State("n", literal),
                        new IConsumeFragment.State("n", intType.withNullability(true), literal)),
                Arguments.of(new IConsumeFragment.State("n", literal),
                        new IConsumeFragment.State("n", new ILiteralFragment(43, intType))),
                // resolved consumes: the stream, the type of the state, the initial state, whose value case breaks on
                // every path in both, the value case, the end case, the stopped case; a resolved consume differs from a
                // checked one
                Arguments.of(resolvedConsumeWithState(),
                        withStateType(resolvedConsumeWithState(), intType.withNullability(true))),
                Arguments.of(resolvedConsume, new IResolvedConsumeFragment(new IResolvedLocalReferenceFragment(s.type(),
                        0, 1), null, resolvedConsume.valueCase(), null, resolvedConsume.stoppedCase())),
                Arguments.of(new IResolvedConsumeFragment(resolvedConsume.stream(), null, resolvedBreakingCase, null,
                                resolvedConsume.stoppedCase()),
                        new IResolvedConsumeFragment(resolvedConsume.stream(), literal, resolvedBreakingCase, null,
                                resolvedConsume.stoppedCase())),
                Arguments.of(resolvedConsume, new IResolvedConsumeFragment(resolvedConsume.stream(), null,
                        new IResolvedBlockFragment(ImmutableList.of(), 2), null, resolvedConsume.stoppedCase())),
                Arguments.of(resolvedConsume, new IResolvedConsumeFragment(resolvedConsume.stream(), null,
                        resolvedConsume.valueCase(), new IResolvedBlockFragment(ImmutableList.of(), 0),
                        resolvedConsume.stoppedCase())),
                Arguments.of(resolvedConsume, new IResolvedConsumeFragment(resolvedConsume.stream(), null,
                        resolvedConsume.valueCase(), null, resolvedStoppedCase(1))),
                Arguments.of(resolvedConsume, new IResolvedConsumeFragment(resolvedConsume.stream(), null,
                        resolvedConsume.valueCase(), null, resolvedConsume.stoppedCase(), true)),
                Arguments.of(new IConsumeFragment(resolvedConsume.stream(),
                        new IConsumeFragment.Case("x", resolvedConsume.valueCase()), null,
                        new IConsumeFragment.Case("reason", resolvedConsume.stoppedCase())), resolvedConsume),
                // continues: the value
                Arguments.of(new IContinueFragment(literal), new IContinueFragment(new ILiteralFragment(43, intType))),
                // subscripts: the array, the index
                Arguments.of(new ISubscriptFragment(xs, literal), new ISubscriptFragment(
                        new IVariableReferenceFragment("ys", xs.type()), literal)),
                Arguments.of(new ISubscriptFragment(xs, literal),
                        new ISubscriptFragment(xs, new ILiteralFragment(43, intType))),
                // nullable field accesses: the record, the ordinal
                Arguments.of(new INullableFieldAccessFragment(nullableR(), 0),
                        new INullableFieldAccessFragment(new IVariableReferenceFragment("s", nullableR().type()), 0)),
                Arguments.of(new INullableFieldAccessFragment(nullableR(), 0),
                        new INullableFieldAccessFragment(nullableR(), 1)),
                // if lets: the variable, the value, the then block, the else block
                Arguments.of(anIfLet, new IIfLetFragment("z", nullableX(), emptyBlock, null)),
                Arguments.of(anIfLet, new IIfLetFragment("y",
                        new IVariableReferenceFragment("w", nullableX().type()), emptyBlock, null)),
                Arguments.of(anIfLet, new IIfLetFragment("y", nullableX(), nonEmptyBlock, null)),
                Arguments.of(anIfLet, new IIfLetFragment("y", nullableX(), emptyBlock, emptyBlock)),
                // resolved if lets: the value, the then block, the else block; a resolved if let differs from a checked
                // one
                Arguments.of(resolvedIfLet, new IResolvedIfLetFragment(new IResolvedLocalReferenceFragment(
                        nullableX().type(), 0, 1), resolvedIfLet.thenBlock(), null)),
                Arguments.of(resolvedIfLet, new IResolvedIfLetFragment(resolvedIfLet.value(),
                        new IResolvedBlockFragment(ImmutableList.of(), 2), null)),
                Arguments.of(resolvedIfLet, new IResolvedIfLetFragment(resolvedIfLet.value(), resolvedIfLet.thenBlock(),
                        new IResolvedBlockFragment(ImmutableList.of(), 0))),
                Arguments.of(new IIfLetFragment("y", resolvedIfLet.value(), resolvedIfLet.thenBlock(), null),
                        resolvedIfLet),
                // switches: the value, the cases, the default block; their cases: the values, the body
                Arguments.of(colorSwitch(), new ISwitchFragment(new IVariableReferenceFragment("d", colorType()),
                        colorSwitch().cases(), emptyBlock)),
                Arguments.of(colorSwitch(), new ISwitchFragment(colorSwitch().value(), ImmutableList.of(
                        new ISwitchFragment.Case(ImmutableList.of(colorType().values().get(1)), emptyBlock)),
                        emptyBlock)),
                Arguments.of(colorSwitch(),
                        new ISwitchFragment(colorSwitch().value(), colorSwitch().cases(), nonEmptyBlock)),
                Arguments.of(colorSwitch().cases().get(0), new ISwitchFragment.Case(colorType().values(), emptyBlock)),
                Arguments.of(colorSwitch().cases().get(0),
                        new ISwitchFragment.Case(colorSwitch().cases().get(0).values(), nonEmptyBlock)),
                // enum literals: the value
                Arguments.of(new ILiteralFragment(colorType().values().get(0), colorType()),
                        new ILiteralFragment(colorType().values().get(1), colorType())),
                // fragments of different kinds whose parts are equal
                Arguments.of(new IStreamType(intType), new IMetaType(intType)),
                Arguments.of(emptyBlock, new IProgramFragment(ImmutableList.of())),
                Arguments.of(new IFunctionDefinitionFragment.Parameter("x", intType), closureX),
                Arguments.of(new IVariableReferenceFragment("id", intToInt), new IFunctionReferenceFragment(
                        new IFunctionDeclarationFragment("id", ImmutableList.of(),
                                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", intType)), intType),
                        ImmutableList.of(), intToInt)),
                Arguments.of(new IFunctionDeclarationFragment("g", ImmutableList.of(), ImmutableList.of(), voidType()),
                        new IFunctionDefinitionFragment("g", ImmutableList.of(), ImmutableList.of(), voidType(),
                                emptyBlock)),
                Arguments.of(typeParameter("range"),
                        new IExternType(new ITypeDeclarationFragment("range", ImmutableList.of(), null), false)),
                Arguments.of(new IPackageStatementFragment(ImmutableList.of("range"), ImmutableList.of()),
                        new ITypeDeclarationFragment("range", ImmutableList.of(), null)),
                Arguments.of(new IModuleFragment("range", ImmutableList.of(), null),
                        new ITypeDeclarationFragment("range", ImmutableList.of(), null)),
                Arguments.of(new ITypeAliasFragment("x", intType), new IVariableReferenceFragment("x", intType)),
                // generic type aliases: the type parameters
                Arguments.of(new ITypeAliasFragment("list", ImmutableList.of(new IGenericType("T", false)),
                                new IArrayType(false, new IGenericType("T", false)), null),
                        new ITypeAliasFragment("list", ImmutableList.of(new IGenericType("U", false)),
                                new IArrayType(false, new IGenericType("U", false)), null)),
                Arguments.of(new IVariableReferenceFragment("x", intType),
                        new IResolvedCaptureReferenceFragment(intType, 0)),
                Arguments.of(new IResolvedLocalReferenceFragment(intType, 0, 0),
                        new IResolvedCaptureReferenceFragment(intType, 0)));
    }

    @ParameterizedTest
    @MethodSource("fragmentsDifferingInOnePart")
    void equalsDifferentPartIsFalse(@Nonnull final IFragment fragment, @Nonnull final IFragment other) {
        assertThat(fragment).isNotEqualTo(other);
        assertThat(other).isNotEqualTo(fragment);
    }

    @Test
    void identityOutsideModuleComparesValues() {
        // two overloaded functions with equal parts are equal, and so are the identities of their variants, although
        // they are different objects: the checker allows overloaded functions only where a name is declared once
        final IOverloadedFunctionFragment id = overloadedIdentity();
        final IOverloadedFunctionFragment equalId = overloadedIdentity();
        assertThat(equalId).isNotSameAs(id).isEqualTo(id);
        final IFunctionIdentityFragment variant = IFunctionIdentityFragment.of(variantOf(id, intType()));
        final IFunctionIdentityFragment equalVariant = IFunctionIdentityFragment.of(variantOf(equalId, intType()));
        assertThat(equalVariant).isNotSameAs(variant).isEqualTo(variant);
        assertThat(equalVariant.hashCode()).isEqualTo(variant.hashCode()).isEqualTo(-1635436447);
        assertThat(variant.module()).isEmpty();
        assertThat(variant.name()).isEqualTo("id");
        assertThat(variant.key()).containsExactly(intType());
        // the same holds for two equal templates and the identities of their template instances
        final IFunctionTemplateFragment same = sameTemplate();
        final IFunctionIdentityFragment instance =
                IFunctionIdentityFragment.of(same).instance(ImmutableList.of(intType()));
        final IFunctionIdentityFragment equalInstance =
                IFunctionIdentityFragment.of(sameTemplate()).instance(ImmutableList.of(intType()));
        assertThat(equalInstance).isNotSameAs(instance).isEqualTo(instance);
        assertThat(equalInstance.hashCode()).isEqualTo(instance.hashCode()).isEqualTo(1846394285);
        assertThat(instance.module()).isEmpty();
        assertThat(instance.name()).isEqualTo("same");
        assertThat(instance.key()).isEmpty();
        assertThat(instance.typeArguments()).containsExactly(intType());
    }

    @Test
    void identityOfFunctionNamedByFragmentFails() {
        // a function outside a module that is neither a variant nor a template, and an extern function
        assertThat(IFunctionIdentityFragment.isNamedByIdentity(identityFunction())).isFalse();
        assertThatThrownBy(() -> IFunctionIdentityFragment.of(identityFunction()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("only a function that FRL-IR defines and that is a member of a module, a variant, or a "
                        + "template has an identity");
        assertThatThrownBy(() -> memberIdentity().instance(ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a template has at least one type parameter");
        assertThatThrownBy(() -> memberIdentity().instance(ImmutableList.of(intType())).instance(
                ImmutableList.of(intType())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a template instance is not a template");
    }

    @Test
    void referenceByFragmentToFunctionNamedByIdentityFails() {
        final IFunctionDefinitionFragment member = memberDefinition();
        assertThatThrownBy(() -> new IFunctionReferenceFragment(member, ImmutableList.of(), member.type()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a reference names a member of a module, a variant, and a template by its identity");
        // a template instance has no type parameters
        final IFunctionTemplateFragment same = sameTemplate();
        assertThatThrownBy(() -> new IFunctionReferenceFragment(
                IFunctionIdentityFragment.of(same).instance(ImmutableList.of(intType())), same.typeParameters(),
                same.parameters(), same.resultType(), ImmutableList.of(intType()),
                new IFunctionType(false, ImmutableList.of(intType(), intType()), booleanType())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a template instance has no type parameters");
    }

    @Test
    void referenceToTemplateInstanceHasSignatureOfInstance() {
        final IFunctionTemplateFragment same = sameTemplate();
        final IFunctionType type = new IFunctionType(false, ImmutableList.of(intType(), intType()), booleanType());
        final IFunctionReferenceFragment reference = IFunctionReferenceFragment.toInstance(
                IFunctionIdentityFragment.of(same).instance(ImmutableList.of(intType())), same.parameters(), type);
        assertThat(reference.function()).isEmpty();
        assertThat(reference.name()).isEqualTo("same");
        assertThat(reference.typeParameters()).isEmpty();
        assertThat(reference.typeArguments()).isEmpty();
        assertThat(reference.parameters()).containsExactly(new IFunctionDefinitionFragment.Parameter("a", intType()),
                new IFunctionDefinitionFragment.Parameter("b", intType()));
        assertThat(reference.resultType()).isEqualTo(booleanType());
        assertThat(reference.type()).isEqualTo(type);
    }

    @Test
    void programWithDefinitionUnderAnotherIdentityFails() {
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of(),
                ImmutableMap.of(memberIdentity(), member("first", "scan"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a table of definitions has each definition under its own identity");
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of(),
                ImmutableMap.of(memberIdentity().instance(ImmutableList.of(intType())), member("first", "scan"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the definition of a template instance has the name of the template and no type "
                        + "parameters");
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of()).definition(memberIdentity()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the table of definitions of the program has no definition for the function next");
    }

    @Test
    void typeAliasInstantiatesTypeWithTypeArguments() {
        final IGenericType t = new IGenericType("T", false);
        final ITypeAliasFragment maybe = new ITypeAliasFragment("maybe", ImmutableList.of(t),
                new IRecordType(false, ImmutableList.of(IRecordType.Field.of(t.withNullability(true), "value"))), null);
        // the type argument takes the place of the type parameter, and T? makes it nullable
        assertThat(maybe.instantiate(ImmutableList.of(intType()))).isEqualTo(new IRecordType(false,
                ImmutableList.of(IRecordType.Field.of(intType().withNullability(true), "value"))));
        // the alias needs one type argument for each type parameter, and one that is not nullable where T? occurs
        assertThatThrownBy(() -> maybe.instantiate(ImmutableList.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> maybe.instantiate(ImmutableList.of(intType(), intType())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> maybe.instantiate(ImmutableList.of(intType().withNullability(true))))
                .isInstanceOf(IllegalArgumentException.class);
        // an alias without type parameters takes no type arguments
        final ITypeAliasFragment row = new ITypeAliasFragment("row", intType());
        assertThat(row.instantiate(ImmutableList.of())).isEqualTo(intType());
        assertThatThrownBy(() -> row.instantiate(ImmutableList.of(intType())))
                .isInstanceOf(IllegalArgumentException.class);
        // the text of an alias shows its type parameters only if it has some
        assertThat(maybe.toString()).contains("typeParameters=[T]");
        assertThat(row.toString()).doesNotContain("typeParameters");
    }

    @Test
    void typeAliasWithInvalidTypeParametersFails() {
        final IGenericType t = new IGenericType("T", false);
        // each type parameter occurs in the type, the names are distinct, and a type parameter has no ?
        assertThatThrownBy(() -> new ITypeAliasFragment("unused", ImmutableList.of(t), intType(), null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ITypeAliasFragment("twice", ImmutableList.of(t, t), new IArrayType(false, t),
                null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ITypeAliasFragment("nullable", ImmutableList.of(t.withNullability(true)),
                new IArrayType(false, t), null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void valueOnlyStatementIsExpressionReturnsIt() {
        final ILetFragment let = new ILetFragment("x", literal42());
        assertThat(new ICheckedBlockFragment(ImmutableList.of(literal42())).value()).contains(literal42());
        // as in Swift, a block of more than one statement has no value, also if its last statement is an expression;
        // nor has a block whose only statement is not an expression, or that has no statements
        assertThat(new ICheckedBlockFragment(ImmutableList.of(let, literal42())).value()).isEmpty();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(let)).value()).isEmpty();
        assertThat(emptyBlock().value()).isEmpty();
    }

    @Nonnull
    static Stream<Arguments> bodiesAndResultTypes() {
        final IBlockFragment valueIsLiteral = new ICheckedBlockFragment(ImmutableList.of(literal42()));
        final IVariableReferenceFragment condition = new IVariableReferenceFragment("c", booleanType());
        final IReturnFragment return42 = new IReturnFragment(literal42());
        final IReturnFragment returnNothing = new IReturnFragment(null);
        final ILetFragment let = new ILetFragment("x", literal42());
        final IClosureFragment returnsOne = new IClosureFragment(ImmutableList.of(), intType(),
                new ICheckedBlockFragment(ImmutableList.of(new IReturnFragment(new ILiteralFragment(1, intType())))));
        return Stream.of(
                // a single expression of the result type
                Arguments.of(valueIsLiteral, intType(), true),
                // a return of a value of the result type on every path
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(let, return42)), intType(), true),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(condition,
                        new ICheckedBlockFragment(ImmutableList.of(return42)),
                        new ICheckedBlockFragment(ImmutableList.of(new IReturnFragment(new ILiteralFragment(43,
                                intType()))))))), intType(), true),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(condition,
                        new ICheckedBlockFragment(ImmutableList.of(return42)), null), return42)), intType(), true),
                // a value of a subtype of the result type: an int is a subtype of an int?, also as the value of a
                // return
                Arguments.of(valueIsLiteral, intType().withNullability(true), true),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(return42)), intType().withNullability(true),
                        true),
                // no value, or a value of another type: there is no promotion, and a nullable type is not a subtype of
                // the type that is not nullable
                Arguments.of(emptyBlock(), intType(), false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(let)), intType(), false),
                Arguments.of(valueIsLiteral, bigintType(), false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(nullableX())), intType(), false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(return42)), bigintType(), false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(returnNothing)), intType(), false),
                // as in Swift, a block of more than one statement gives its value with a return
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(let, literal42())), intType(), false),
                // a path that reaches the end of the block without a return: an if without an else, and a for loop,
                // whose array can be empty
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(condition,
                        new ICheckedBlockFragment(ImmutableList.of(return42)), null))), intType(), false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IForFragment("x",
                        new IVariableReferenceFragment("xs", new IArrayType(false, intType())),
                        new ICheckedBlockFragment(ImmutableList.of(return42))))), intType(), false),
                // a void function discards the value of a single expression, and its returns have no value
                Arguments.of(valueIsLiteral, voidType(), true),
                Arguments.of(emptyBlock(), voidType(), true),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(let, returnNothing)), voidType(), true),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(return42)), voidType(), false),
                // the returns of a closure in the block leave the closure, so they do not count
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(returnsOne, returnNothing)), voidType(), true),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(returnsOne)), intType(), false),
                // a block that yields is the body of no function or closure, since a yield belongs to a stream block
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42()))), voidType(),
                        false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42()))),
                        new IStreamType(intType()), false),
                // also not in a block of a statement of control flow, and it cannot break a stream or consume one
                // either; a statement of control flow without them is a statement like any other
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(condition,
                        new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42()))), null))),
                        voidType(), false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null))), voidType(),
                        false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IConsumeFragment(
                        new IVariableReferenceFragment("s", new IStreamType(intType())),
                        new IConsumeFragment.Case("x", emptyBlock()), null, stoppedCase()))), voidType(), false),
                Arguments.of(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(condition, valueIsLiteral,
                        null))), voidType(), true));
    }

    @ParameterizedTest
    @MethodSource("bodiesAndResultTypes")
    void isBodyOfResultTypeMatchesValueOrIsVoid(@Nonnull final IBlockFragment body, @Nonnull final IType resultType,
                                                final boolean expected) {
        assertThat(body.isBodyOf(resultType)).isEqualTo(expected);
    }

    @Test
    void yieldsReturnsYieldsAmongStatementsOfBlock() {
        final IYieldFragment yieldOf42 = new IYieldFragment(literal42());
        final IYieldFragment yieldOf7 = new IYieldFragment(new ILiteralFragment(7, intType()));
        assertThat(new ICheckedBlockFragment(ImmutableList.of(yieldOf42, new ILetFragment("x", literal42()),
                yieldOf7)).yields()).containsExactly(yieldOf42, yieldOf7);
        assertThat(new ICheckedBlockFragment(ImmutableList.of(literal42())).yields()).isEmpty();
        assertThat(emptyBlock().yields()).isEmpty();
        // the yields of a nested stream block belong to that stream block
        final IStreamBlockFragment stream =
                new IStreamBlockFragment(intType(), new ICheckedBlockFragment(ImmutableList.of(yieldOf42)));
        assertThat(stream.body().yields()).containsExactly(yieldOf42);
        assertThat(new ICheckedBlockFragment(ImmutableList.of(stream)).yields()).isEmpty();
        // the blocks of statements of control flow run as part of the block, so their yields are yields of the block
        final IIfFragment ifYields = new IIfFragment(new IVariableReferenceFragment("c", booleanType()),
                new ICheckedBlockFragment(ImmutableList.of(yieldOf42)),
                new ICheckedBlockFragment(ImmutableList.of(yieldOf7)));
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IForFragment("x",
                new IVariableReferenceFragment("xs", new IArrayType(false, intType())),
                new ICheckedBlockFragment(ImmutableList.of(ifYields))))).yields()).containsExactly(yieldOf42, yieldOf7);
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IConsumeFragment(
                new IVariableReferenceFragment("s", new IStreamType(intType())),
                new IConsumeFragment.Case("x", new ICheckedBlockFragment(ImmutableList.of(yieldOf42))),
                new IConsumeFragment.Case(null, new ICheckedBlockFragment(ImmutableList.of(yieldOf7))), stoppedCase())))
                .yields()).containsExactly(yieldOf42, yieldOf7);
    }

    @Test
    void returnsReturnsReturnsAmongStatementsOfBlock() {
        final IReturnFragment return42 = new IReturnFragment(literal42());
        final IReturnFragment return7 = new IReturnFragment(new ILiteralFragment(7, intType()));
        // the blocks of statements of control flow run as part of the block, so their returns are returns of the block
        final IIfFragment ifReturns = new IIfFragment(new IVariableReferenceFragment("c", booleanType()),
                new ICheckedBlockFragment(ImmutableList.of(return42)), null);
        final IForFragment forReturns = new IForFragment("x",
                new IVariableReferenceFragment("xs", new IArrayType(false, intType())),
                new ICheckedBlockFragment(ImmutableList.of(return7)));
        assertThat(new ICheckedBlockFragment(ImmutableList.of(ifReturns, forReturns, return42)).returns())
                .containsExactly(return42, return7, return42);
        assertThat(new ICheckedBlockFragment(ImmutableList.of(literal42())).returns()).isEmpty();
        // the returns of a closure or a function in the block leave that closure or that function
        final IClosureFragment closure = new IClosureFragment(ImmutableList.of(), intType(),
                new ICheckedBlockFragment(ImmutableList.of(return42)));
        final IFunctionDefinitionFragment function = new IFunctionDefinitionFragment("f", ImmutableList.of(),
                ImmutableList.of(), intType(), new ICheckedBlockFragment(ImmutableList.of(return7)));
        assertThat(new ICheckedBlockFragment(ImmutableList.of(closure, function)).returns()).isEmpty();
    }

    @Test
    void completesNormallyIsFalseIfNoPathReachesEndOfBlock() {
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", booleanType());
        final IBlockFragment returns = new ICheckedBlockFragment(ImmutableList.of(new IReturnFragment(null)));
        final IBlockFragment breaks = new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null)));
        // a return and a yield break do not complete normally, and neither does an if with an else whose blocks both
        // do not, or a consume whose end case does not
        assertThat(returns.completesNormally()).isFalse();
        assertThat(breaks.completesNormally()).isFalse();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c, returns, breaks))).completesNormally())
                .isFalse();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(consumeOfT(new IConsumeFragment.Case(null, breaks))))
                .completesNormally()).isFalse();
        // a path reaches the end of a block without statements, of an if without an else or with an else that
        // completes normally, of a for loop, whose array can be empty, and of a consume without an end case
        assertThat(emptyBlock().completesNormally()).isTrue();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c, returns, null))).completesNormally())
                .isTrue();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c, returns, emptyBlock())))
                .completesNormally()).isTrue();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IForFragment("x",
                new IVariableReferenceFragment("xs", new IArrayType(false, intType())), returns)))
                .completesNormally()).isTrue();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(consumeOfT(null))).completesNormally()).isTrue();
    }

    @Test
    void completesNormallyOfContinueAndIfLetFollowsTheirPaths() {
        final IBlockFragment returns = new ICheckedBlockFragment(ImmutableList.of(new IReturnFragment(null)));
        final IBlockFragment breaks = new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null)));
        // a continue does not complete normally, and an if let does not if both of its blocks do not, as for an if
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IContinueFragment(literal42()))).completesNormally())
                .isFalse();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IIfLetFragment("y", nullableX(), returns, breaks)))
                .completesNormally()).isFalse();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IIfLetFragment("y", nullableX(), returns, null)))
                .completesNormally()).isTrue();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IIfLetFragment("y", nullableX(), returns,
                emptyBlock()))).completesNormally()).isTrue();
    }

    @Test
    void typeOfSubscriptIsElementTypeOfArray() {
        final IVariableReferenceFragment entries =
                new IVariableReferenceFragment("entries", new IArrayType(false, intType().withNullability(true)));
        // the subscript of an array of a nullable type is nullable, and the index does not make it nullable
        assertThat(new ISubscriptFragment(entries, literal42()).type()).isEqualTo(intType().withNullability(true));
        // a subscript needs an array that is not nullable and an int index
        assertThatThrownBy(() -> new ISubscriptFragment(new IVariableReferenceFragment("xs",
                new IArrayType(true, intType())), literal42())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ISubscriptFragment(literal42(), literal42()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ISubscriptFragment(entries, new ILiteralFragment(0L, bigintType())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ISubscriptFragment(entries, nullableX()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void typeOfNullableFieldAccessIsTypeOfFieldMadeNullableOnce() {
        // the access gives null for a null record, so a field that is not nullable becomes nullable, and a nullable one
        // keeps its type
        assertThat(new INullableFieldAccessFragment(nullableR(), 0).type())
                .isEqualTo(bigintType().withNullability(true));
        assertThat(new INullableFieldAccessFragment(nullableR(), 1).type())
                .isEqualTo(stringType().withNullability(true));
        // a record that is not nullable takes a field access, and the access needs a field of the record
        assertThatThrownBy(() -> new INullableFieldAccessFragment(
                new IVariableReferenceFragment("r", recordOfIdAndString()), 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new INullableFieldAccessFragment(nullableR(), 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new INullableFieldAccessFragment(nullableX(), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void variableTypeOfIfLetIsTypeOfValueWithoutNullability() {
        assertThat(new IIfLetFragment("y", nullableX(), emptyBlock(), null).variableType()).isEqualTo(intType());
    }

    @Test
    void continuesOfValueCaseExcludeThoseOfNestedConsume() {
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", booleanType());
        final IBlockFragment continues =
                new ICheckedBlockFragment(ImmutableList.of(new IContinueFragment(literal42())));
        final IConsumeFragment inner = new IConsumeFragment(new IVariableReferenceFragment("t",
                new IStreamType(intType())), new IConsumeFragment.State("m", new ILiteralFragment(true, booleanType())),
                new IConsumeFragment.Case("y", new ICheckedBlockFragment(ImmutableList.of(
                        new IContinueFragment(new ILiteralFragment(false, booleanType()))))), null, stoppedCase());
        final IBlockFragment body =
                new ICheckedBlockFragment(ImmutableList.of(inner, new IIfFragment(c, continues, continues)));
        // the continues of the if belong to the value case, and the continue of the inner consume to that consume,
        // so the state of the outer consume can have another type
        assertThat(body.continues()).containsExactly(new IContinueFragment(literal42()),
                new IContinueFragment(literal42()));
        assertThat(new IConsumeFragment(new IVariableReferenceFragment("s", new IStreamType(intType())),
                new IConsumeFragment.State("n", literal42()), new IConsumeFragment.Case("x", body), null,
                stoppedCase()).state()).contains(new IConsumeFragment.State("n", literal42()));
    }

    @Test
    void constructorIllFormedConsumeStateContinueOrIfLetFails() {
        final IVariableReferenceFragment s = new IVariableReferenceFragment("s", new IStreamType(intType()));
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", booleanType());
        final IConsumeFragment.State state = new IConsumeFragment.State("n", literal42());
        final IBlockFragment continues =
                new ICheckedBlockFragment(ImmutableList.of(new IContinueFragment(literal42())));
        final IConsumeFragment.Case continuingCase = new IConsumeFragment.Case("x", continues);
        // with a state, every path through the value case ends with a continue or a yield break
        assertThatThrownBy(() -> new IConsumeFragment(s, state, new IConsumeFragment.Case("x", emptyBlock()), null,
                stoppedCase())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IConsumeFragment(s, state, new IConsumeFragment.Case("x",
                new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c, continues, null)))), null, stoppedCase()))
                .isInstanceOf(IllegalArgumentException.class);
        // a continue gives a value of the type of the state
        assertThatThrownBy(() -> new IConsumeFragment(s, new IConsumeFragment.State("n",
                new ILiteralFragment(42L, bigintType())), continuingCase, null, stoppedCase()))
                .isInstanceOf(IllegalArgumentException.class);
        // only the value case of a consume with a state continues
        assertThatThrownBy(() -> new IConsumeFragment(s, continuingCase, null, stoppedCase()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IConsumeFragment(s, state, continuingCase,
                new IConsumeFragment.Case(null, continues), stoppedCase()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IConsumeFragment(s, state, continuingCase, null,
                new IConsumeFragment.Case("reason", new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c,
                        continues, new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null)))))))))
                .isInstanceOf(IllegalArgumentException.class);
        // a continue in a for loop would leave the loop too, and a stream block and a program have none of their own
        assertThatThrownBy(() -> new IForFragment("x",
                new IVariableReferenceFragment("xs", new IArrayType(false, intType())), continues))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IStreamBlockFragment(intType(), continues))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of(new IContinueFragment(literal42()))))
                .isInstanceOf(IllegalArgumentException.class);
        // the value of an if let can be null
        assertThatThrownBy(() -> new IIfLetFragment("y", literal42(), emptyBlock(), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructorStatementAfterStatementNotCompletingNormallyFails() {
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", booleanType());
        final IBlockFragment returns = new ICheckedBlockFragment(ImmutableList.of(new IReturnFragment(null)));
        // no statement can follow a statement that does not complete normally, since it would never run
        assertThatThrownBy(() -> new ICheckedBlockFragment(ImmutableList.of(new IReturnFragment(null), literal42())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null),
                new IYieldFragment(literal42())))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c, returns, returns),
                literal42()))).isInstanceOf(IllegalArgumentException.class);
        // a statement can follow one that completes normally on some path
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c, returns, null), literal42()))
                .statements()).hasSize(2);
    }

    @Test
    void constructorReturnOutsideFunctionOrClosureFails() {
        final IReturnFragment returnNothing = new IReturnFragment(null);
        // a return leaves a function or a closure, so a program cannot have one, also not in a block of an if, and a
        // stream block cannot have one either, since a yield break ends it
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of(returnNothing)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of(new IIfFragment(
                new IVariableReferenceFragment("c", booleanType()),
                new ICheckedBlockFragment(ImmutableList.of(returnNothing)), null))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IStreamBlockFragment(intType(),
                new ICheckedBlockFragment(ImmutableList.of(returnNothing))))
                .isInstanceOf(IllegalArgumentException.class);
        // a closure in a stream block can return
        final IClosureFragment closure = new IClosureFragment(ImmutableList.of(), voidType(),
                new ICheckedBlockFragment(ImmutableList.of(returnNothing)));
        assertThat(new IStreamBlockFragment(intType(), new ICheckedBlockFragment(ImmutableList.of(closure))).body()
                .statements()).containsExactly(closure);
        // the value of a return is not void
        final IFunctionDeclarationFragment g =
                new IFunctionDeclarationFragment("g", ImmutableList.of(), ImmutableList.of(), voidType());
        assertThatThrownBy(() -> new IReturnFragment(new IFunctionCallFragment(
                new IFunctionReferenceFragment(g, ImmutableList.of(), g.type()), ImmutableList.of())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructorIllFormedFragmentFails() {
        // a body must end with a value of the result type, unless that is void
        assertThatThrownBy(() -> new IFunctionDefinitionFragment("f", ImmutableList.of(), ImmutableList.of(), intType(),
                emptyBlock())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IClosureFragment(ImmutableList.of(), intType(),
                new ICheckedBlockFragment(ImmutableList.of(new ILiteralFragment(42L, bigintType())))))
                .isInstanceOf(IllegalArgumentException.class);
        // void is only a result type, and it is never nullable
        assertThatThrownBy(() -> new IPrimitiveType(IPrimitiveType.Kind.VOID, true))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> voidType().withNullability(true)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IArrayType(false, voidType())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IStreamType(voidType())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IRecordType.Field.unnamedOf(voidType())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionType(false, ImmutableList.of(voidType()), intType()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDefinitionFragment.Parameter("x", voidType()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IClosureFragment.Parameter("x", voidType()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ILetFragment("x", new IFunctionCallFragment(
                new IVariableReferenceFragment("g", new IFunctionType(false, ImmutableList.of(), voidType())),
                ImmutableList.of())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IYieldFragment(new IFunctionCallFragment(new IVariableReferenceFragment("g",
                new IFunctionType(false, ImmutableList.of(), voidType())), ImmutableList.of())))
                .isInstanceOf(IllegalArgumentException.class);
        // a yield belongs to a stream block, so neither a function, a closure, nor a program can yield, and a stream
        // block yields values of its element type, which cannot be void
        final IBlockFragment yieldsLiteral =
                new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42())));
        assertThatThrownBy(() -> new IFunctionDefinitionFragment("f", ImmutableList.of(), ImmutableList.of(),
                new IStreamType(intType()), yieldsLiteral)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IClosureFragment(ImmutableList.of(), voidType(), yieldsLiteral))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IProgramFragment(yieldsLiteral.statements()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IStreamBlockFragment(bigintType(), yieldsLiteral))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IStreamBlockFragment(voidType(), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        // the same holds for the blocks of statements of control flow, and for yield breaks and consumes
        final IIfFragment ifYields =
                new IIfFragment(new IVariableReferenceFragment("c", booleanType()), yieldsLiteral, null);
        final IVariableReferenceFragment s = new IVariableReferenceFragment("s", new IStreamType(intType()));
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of(ifYields)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IStreamBlockFragment(bigintType(),
                new ICheckedBlockFragment(ImmutableList.of(ifYields)))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDefinitionFragment("f", ImmutableList.of(), ImmutableList.of(),
                voidType(), new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null)))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IClosureFragment(ImmutableList.of(), voidType(), new ICheckedBlockFragment(
                ImmutableList.of(new IConsumeFragment(s, new IConsumeFragment.Case("x", emptyBlock()), null,
                        stoppedCase()))))).isInstanceOf(IllegalArgumentException.class);
        // the condition of an if is a boolean that is not nullable, and a for loop iterates over an array that is not
        // nullable
        assertThatThrownBy(() -> new IIfFragment(literal42(), emptyBlock(), null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IIfFragment(new IVariableReferenceFragment("c",
                booleanType().withNullability(true)), emptyBlock(), null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IForFragment("x", literal42(), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IForFragment("x",
                new IVariableReferenceFragment("xs", new IArrayType(true, intType())), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        // a consume consumes a stream; its value case and its stopped case bind a name, and its end case binds none
        assertThatThrownBy(() -> new IConsumeFragment(literal42(), new IConsumeFragment.Case("x", emptyBlock()), null,
                stoppedCase())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IConsumeFragment(s, new IConsumeFragment.Case(null, emptyBlock()), null,
                stoppedCase())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IConsumeFragment(s, new IConsumeFragment.Case("x", emptyBlock()),
                new IConsumeFragment.Case("y", emptyBlock()), stoppedCase()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IConsumeFragment(s, new IConsumeFragment.Case("x", emptyBlock()), null,
                new IConsumeFragment.Case(null, stoppedCase().body()))).isInstanceOf(IllegalArgumentException.class);
        // every consume has a stopped case, since the reason of a stop has to be communicated outward
        assertThatThrownBy(() -> new IConsumeFragment(s, new IConsumeFragment.Case("x", emptyBlock()), null, null))
                .isInstanceOf(NullPointerException.class);
        // the reason of a yield break is a stopReason, which is not nullable, and no other enum is one
        assertThatThrownBy(() -> new IYieldBreakFragment(literal42())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IYieldBreakFragment(new IVariableReferenceFragment("reason",
                stopReasonType().withNullability(true)))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IYieldBreakFragment(new IVariableReferenceFragment("reason",
                new IEnumType(false, ImmutableList.of(new IEnumType.Value("TIME_LIMIT_REACHED", 2))))))
                .isInstanceOf(IllegalArgumentException.class);
        // the name of a type alias can be written
        assertThatThrownBy(() -> new ITypeAliasFragment("", intType())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ITypeAliasFragment("a`b", intType())).isInstanceOf(IllegalArgumentException.class);
        // the parameters of a declared function have distinct names
        assertThatThrownBy(() -> new IFunctionDeclarationFragment("f", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", intType()),
                        new IFunctionDefinitionFragment.Parameter("x", intType())), voidType()))
                .isInstanceOf(IllegalArgumentException.class);
        // the named fields of a record have distinct names, since a field access can name a field
        assertThatThrownBy(() -> new IRecordType(false, ImmutableList.of(IRecordType.Field.of(intType(), "a"),
                IRecordType.Field.of(bigintType(), "a")))).isInstanceOf(IllegalArgumentException.class);
        // a field access needs a record that is not nullable, and the ordinal of a field of that record
        final IVariableReferenceFragment r = new IVariableReferenceFragment("r", recordOfIdAndString());
        assertThatThrownBy(() -> new IFieldAccessFragment(literal42(), 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFieldAccessFragment(new IVariableReferenceFragment("r",
                recordOfIdAndString().withNullability(true)), 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFieldAccessFragment(r, -1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFieldAccessFragment(r, 2)).isInstanceOf(IllegalArgumentException.class);
        // the named fields of a record constructor have distinct names
        assertThatThrownBy(() -> new IRecordConstructorFragment(false, ImmutableList.of(
                IRecordConstructorFragment.Field.of(literal42(), "a"), IRecordConstructorFragment.Field.of(literal42(),
                        "a")))).isInstanceOf(IllegalArgumentException.class);
        // the value of a field is not void, its name can be written, and only a named field has a number
        final IFunctionDeclarationFragment g =
                new IFunctionDeclarationFragment("g", ImmutableList.of(), ImmutableList.of(), voidType());
        assertThatThrownBy(() -> IRecordConstructorFragment.Field.unnamedOf(new IFunctionCallFragment(
                new IFunctionReferenceFragment(g, ImmutableList.of(), g.type()), ImmutableList.of())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IRecordConstructorFragment.Field.of(literal42(), "a`b"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IRecordConstructorFragment.Field(literal42(), Optional.empty(), Optional.of(1)))
                .isInstanceOf(IllegalArgumentException.class);
        // a reference gives each type parameter of its function a type argument
        assertThatThrownBy(() -> new IFunctionReferenceFragment(identityFunction(), ImmutableList.of(),
                new IFunctionType(false, ImmutableList.of(intType()), intType())))
                .isInstanceOf(IllegalArgumentException.class);
        // a package statement can only be the first statement of a program
        assertThatThrownBy(() -> new IProgramFragment(ImmutableList.of(rangeDeclaration(), abcPackage())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructorIllFormedResolvedFragmentFails() {
        // an address, an index, and a number of slots cannot be negative
        assertThatThrownBy(() -> new IResolvedLocalReferenceFragment(intType(), -1, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedLocalReferenceFragment(intType(), 0, -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedCaptureReferenceFragment(intType(), -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedBlockFragment(ImmutableList.of(), -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedProgramFragment(ImmutableList.of(), -1))
                .isInstanceOf(IllegalArgumentException.class);
        // a resolved block and a resolved program check their statements as the checked kinds do
        assertThatThrownBy(() -> new IResolvedBlockFragment(ImmutableList.of(new IReturnFragment(null), literal42()),
                0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedProgramFragment(ImmutableList.of(new IReturnFragment(null)), 0))
                .isInstanceOf(IllegalArgumentException.class);
        // a closure or a stream block captures a variable once, so no two of its captures are equal, and a parameter
        // of a closure has a type other than void
        final IResolvedLocalReferenceFragment a = new IResolvedLocalReferenceFragment(intType(), 0, 0);
        final IResolvedBlockFragment emptyBlock = new IResolvedBlockFragment(ImmutableList.of(), 1);
        assertThatThrownBy(() -> new IResolvedClosureFragment(ImmutableList.of(), voidType(), emptyBlock,
                ImmutableList.of(a, a))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedStreamBlockFragment(intType(), emptyBlock, ImmutableList.of(a, a)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedClosureFragment(ImmutableList.of(voidType()), voidType(), emptyBlock,
                ImmutableList.of())).isInstanceOf(IllegalArgumentException.class);
        // the resolved kinds of statements check their parts as the checked kinds do: a let has a value, a for loop
        // iterates over an array that is not nullable and has no continue, an if let tests a nullable value, and the
        // cases of a consume follow the rules of a consume
        assertThatThrownBy(() -> new IResolvedLetFragment(new IFunctionCallFragment(
                new IVariableReferenceFragment("g", new IFunctionType(false, ImmutableList.of(), voidType())),
                ImmutableList.of()))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedForFragment(literal42(), emptyBlock))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedForFragment(new IResolvedLocalReferenceFragment(
                new IArrayType(true, intType()), 0, 0), emptyBlock)).isInstanceOf(IllegalArgumentException.class);
        final IResolvedBlockFragment continues =
                new IResolvedBlockFragment(ImmutableList.of(new IContinueFragment(literal42())), 2);
        assertThatThrownBy(() -> new IResolvedForFragment(new IResolvedLocalReferenceFragment(
                new IArrayType(false, intType()), 0, 0), continues)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedIfLetFragment(literal42(), emptyBlock, null))
                .isInstanceOf(IllegalArgumentException.class);
        final IResolvedConsumeFragment consume = resolvedConsume();
        assertThatThrownBy(() -> new IResolvedConsumeFragment(literal42(), null, consume.valueCase(), null,
                consume.stoppedCase())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedConsumeFragment(consume.stream(), null, consume.valueCase(), null,
                emptyBlock)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedConsumeFragment(consume.stream(), null, continues, null,
                consume.stoppedCase())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedConsumeFragment(consume.stream(), literal42(), emptyBlock, null,
                resolvedStoppedCase(1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedConsumeFragment(consume.stream(), literal42(), continues, continues,
                resolvedStoppedCase(1))).isInstanceOf(IllegalArgumentException.class);
        // the body of a resolved closure gives a value of its result type, and a resolved stream block yields values
        // of its element type, as for the checked kinds
        assertThatThrownBy(() -> new IResolvedClosureFragment(ImmutableList.of(), intType(), emptyBlock,
                ImmutableList.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedStreamBlockFragment(bigintType(),
                new IResolvedBlockFragment(ImmutableList.of(new IYieldFragment(literal42())), 0), ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void withStatementsKeepsKindOfBlockAndNumberOfSlots() {
        final ImmutableList<IStatementFragment> statements = ImmutableList.of(literal42());
        assertThat(emptyBlock().withStatements(statements)).isEqualTo(new ICheckedBlockFragment(statements));
        assertThat(new IResolvedBlockFragment(ImmutableList.of(), 2).withStatements(statements))
                .isEqualTo(new IResolvedBlockFragment(statements, 2));
    }

    @Test
    void constructorIllFormedOverloadedFunctionOrVariantFails() {
        final IOverloadedFunctionFragment overloaded = overloadedIdentity();
        final IFunctionDefinitionFragment.Parameter xOfInt = new IFunctionDefinitionFragment.Parameter("x", intType());
        // an overloaded function has type parameters, which are the keys of its variants, and distinct parameters
        assertThatThrownBy(() -> new IOverloadedFunctionFragment("f", ImmutableList.of(), ImmutableList.of(),
                ImmutableList.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IOverloadedFunctionFragment("f", ImmutableList.of(typeParameter("T")),
                ImmutableList.of(xOfInt, xOfInt), ImmutableList.of())).isInstanceOf(IllegalArgumentException.class);
        // a variant has one concrete type argument for each type parameter, which is not void
        assertThatThrownBy(() -> new IOverloadedFunctionFragment.Variant(overloaded, ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IOverloadedFunctionFragment.Variant(overloaded,
                ImmutableList.of(intType(), intType()))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IOverloadedFunctionFragment.Variant(overloaded,
                ImmutableList.of(new IArrayType(false, typeParameter("U")))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IOverloadedFunctionFragment.Variant(overloaded, ImmutableList.of(voidType())))
                .isInstanceOf(IllegalArgumentException.class);
        // an overloaded function has at least one variant, and each function of its block is a variant of it
        assertThatThrownBy(() -> new IOverloadedFunctionBlockFragment(overloaded, ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("an overloaded function has at least one variant");
        assertThatThrownBy(() -> new IOverloadedFunctionBlockFragment(overloadedIdentityOfScan(),
                ImmutableList.of(intVariantDefinition())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the variants of an overloaded function are variants of it");
        assertThatThrownBy(() -> new IOverloadedFunctionBlockFragment(overloaded,
                ImmutableList.of(new IFunctionDeclarationFragment("id", ImmutableList.of(), ImmutableList.of(xOfInt),
                        intType()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the variants of an overloaded function are variants of it");
        // a variant has the name of its overloaded function, no type parameters, and the parameters for its key
        final IBlockFragment xOfIntIsValue =
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x", intType()))));
        assertThatThrownBy(() -> new IFunctionDefinitionFragment("other", ImmutableList.of(), ImmutableList.of(xOfInt),
                intType(), xOfIntIsValue, ImmutableList.of(), intVariant()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDeclarationFragment("id", ImmutableList.of(typeParameter("U")),
                ImmutableList.of(xOfInt), intType(), ImmutableList.of(), null, intVariant()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDeclarationFragment("id", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", bigintType())), intType(),
                ImmutableList.of(), null, intVariant())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDeclarationFragment("id", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter(null, "x", intType())), intType(),
                ImmutableList.of(), null, intVariant())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDeclarationFragment("id", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", "y", intType())), intType(),
                ImmutableList.of(), null, intVariant())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDeclarationFragment("id", ImmutableList.of(), ImmutableList.of(),
                intType(), ImmutableList.of(), null, intVariant())).isInstanceOf(IllegalArgumentException.class);
        // the result type is the variant's own
        assertThat(new IFunctionDeclarationFragment("id", ImmutableList.of(), ImmutableList.of(xOfInt), stringType(),
                ImmutableList.of(), null, intVariant()).variant()).contains(intVariant());
    }

    @Test
    void parametersOfVariantReplaceTypeParametersWithTypeArguments() {
        final IGenericType a = typeParameter("A");
        final IGenericType b = typeParameter("B");
        final IOverloadedFunctionFragment overloaded = new IOverloadedFunctionFragment("f", ImmutableList.of(a, b),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter(null, "x", a.withNullability(true)),
                        new IFunctionDefinitionFragment.Parameter("with", "g",
                                new IFunctionType(false, ImmutableList.of(new IArrayType(false, b)), a)),
                        new IFunctionDefinitionFragment.Parameter("digits", intType())), ImmutableList.of());
        // a type parameter that occurs as A? becomes its type argument made nullable, also if that is nullable already;
        // a parameter without type parameters stays as it is
        assertThat(overloaded.parametersOfVariant(ImmutableList.of(bigintType(), stringType().withNullability(true))))
                .containsExactly(
                        new IFunctionDefinitionFragment.Parameter(null, "x", bigintType().withNullability(true)),
                        new IFunctionDefinitionFragment.Parameter("with", "g", new IFunctionType(false,
                                ImmutableList.of(new IArrayType(false, stringType().withNullability(true))),
                                bigintType())),
                        new IFunctionDefinitionFragment.Parameter("digits", intType()));
        assertThat(overloaded.parametersOfVariant(ImmutableList.of(intType().withNullability(true), intType())).get(0))
                .isEqualTo(new IFunctionDefinitionFragment.Parameter(null, "x", intType().withNullability(true)));
        // a stream type cannot be made nullable
        assertThatThrownBy(() ->
                overloaded.parametersOfVariant(ImmutableList.of(new IStreamType(intType()), intType())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void packageStatementOfProgramIsItsFirstStatement() {
        assertThat(new IProgramFragment(ImmutableList.of(abcPackage(), rangeDeclaration())).packageStatement())
                .contains(abcPackage());
        assertThat(new IProgramFragment(ImmutableList.of(rangeDeclaration())).packageStatement()).isEmpty();
        assertThat(new IProgramFragment(ImmutableList.of()).packageStatement()).isEmpty();
    }

    @Test
    void constructorIllFormedPackageStatementFails() {
        // the name of a package has one part at least, and each part is a name
        assertThatThrownBy(() -> new IPackageStatementFragment(ImmutableList.of(), ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IPackageStatementFragment(ImmutableList.of("com", ""), ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IPackageStatementFragment(ImmutableList.of("a`b"), ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructorIllFormedModuleOrMemberFails() {
        // the name of a module is a name
        assertThatThrownBy(() -> new IModuleFragment("", ImmutableList.of(), null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IModuleFragment("a`b", ImmutableList.of(), null))
                .isInstanceOf(IllegalArgumentException.class);
        // the members of a block are declarations and definitions of types and functions that record its module
        assertThatThrownBy(() -> new IModuleBlockFragment(scanModule(), ImmutableList.of(rangeDeclaration())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IModuleBlockFragment(
                new IModuleFragment("scans", ImmutableList.of(), abcPackage()), ImmutableList.of(rangeOfScan())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IModuleBlockFragment(scanModule(),
                ImmutableList.of(new ILetFragment("x", literal42()))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IModuleBlockFragment(scanModule(), ImmutableList.of(scanModule())))
                .isInstanceOf(IllegalArgumentException.class);
        // a variant is a member of the module of its overloaded function
        final IFunctionDefinitionFragment.Parameter xOfInt = new IFunctionDefinitionFragment.Parameter("x", intType());
        final IOverloadedFunctionFragment.Variant variantOfScan =
                new IOverloadedFunctionFragment.Variant(overloadedIdentityOfScan(), ImmutableList.of(intType()));
        assertThatThrownBy(() -> new IFunctionDeclarationFragment("id", ImmutableList.of(), ImmutableList.of(xOfInt),
                intType(), ImmutableList.of(), null, intVariant(), scanModule()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDeclarationFragment("id", ImmutableList.of(), ImmutableList.of(xOfInt),
                intType(), ImmutableList.of(), null, variantOfScan)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionDefinitionFragment("id", ImmutableList.of(), ImmutableList.of(xOfInt),
                intType(), new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x", intType())))),
                ImmutableList.of(), intVariant(), scanModule())).isInstanceOf(IllegalArgumentException.class);
        assertThat(new IFunctionDeclarationFragment("id", ImmutableList.of(), ImmutableList.of(xOfInt), intType(),
                ImmutableList.of(), null, variantOfScan, scanModule()).module()).contains(scanModule());
    }

    @Test
    void constructorArrayElementOfOtherTypeFails() {
        // there is no promotion, so an element of another kind does not fit, and a nullable element does not fit an
        // array whose elements are not nullable
        assertThatThrownBy(() -> new IArrayConstructorFragment(new IArrayType(false, bigintType()),
                ImmutableList.of(literal42()))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IArrayConstructorFragment(new IArrayType(false, intType()),
                ImmutableList.of(nullableX()))).isInstanceOf(IllegalArgumentException.class);
        assertThat(new IArrayConstructorFragment(new IArrayType(false, intType()), ImmutableList.of(literal42()))
                .type()).isEqualTo(new IArrayType(false, intType()));
    }

    /**
     * Returns pairs of types, and whether the first type is a subtype of the second type, see
     * {@link IType#isSubtypeOf}.
     */
    @Nonnull
    static Stream<Arguments> typesAndSubtyping() {
        final IType intType = intType();
        final IType nullableInt = intType.withNullability(true);
        final IVectorType vector = new IVectorType(false, IPrimitiveType.Kind.FLOAT, 3);
        final IExternType range = new IExternType(rangeDeclaration(), false);
        final IGenericType t = typeParameter("T");
        final IRecordType recordOfA = new IRecordType(false, ImmutableList.of(IRecordType.Field.of(intType, "a")));
        final IRecordType recordOfNullableA =
                new IRecordType(false, ImmutableList.of(IRecordType.Field.of(nullableInt, "a")));
        final IFunctionType intToInt = new IFunctionType(false, ImmutableList.of(intType), intType);
        final IFunctionType nullableIntToInt = new IFunctionType(false, ImmutableList.of(nullableInt), intType);
        final IFunctionType intToNullableInt = new IFunctionType(false, ImmutableList.of(intType), nullableInt);
        return Stream.of(
                // a type is a subtype of itself and of its nullable version, but a nullable type is not a subtype of
                // the type that is not nullable
                Arguments.of(intType, intType, true),
                Arguments.of(intType, nullableInt, true),
                Arguments.of(nullableInt, nullableInt, true),
                Arguments.of(nullableInt, intType, false),
                Arguments.of(voidType(), voidType(), true),
                // there is no promotion: the kinds of the types are the same
                Arguments.of(intType, bigintType(), false),
                Arguments.of(intType, bigintType().withNullability(true), false),
                Arguments.of(intType, voidType(), false),
                Arguments.of(intType, new IArrayType(false, intType), false),
                // a vector, an enum, an extern type, and a type parameter: the same type, apart from the nullability
                Arguments.of(vector, vector.withNullability(true), true),
                Arguments.of(vector.withNullability(true), vector, false),
                Arguments.of(vector, new IVectorType(false, IPrimitiveType.Kind.FLOAT, 4), false),
                Arguments.of(vector, new IVectorType(false, IPrimitiveType.Kind.DOUBLE, 3), false),
                Arguments.of(colorType(), colorType().withNullability(true), true),
                Arguments.of(colorType().withNullability(true), colorType(), false),
                Arguments.of(colorType(), new IEnumType(true, ImmutableList.of(new IEnumType.Value("RED", 0))), false),
                Arguments.of(range, range.withNullability(true), true),
                Arguments.of(range.withNullability(true), range, false),
                Arguments.of(t, t.withNullability(true), true),
                Arguments.of(t.withNullability(true), t, false),
                Arguments.of(t, typeParameter("U").withNullability(true), false),
                // an array and a stream: the element type is a subtype of the other element type, at every depth
                Arguments.of(new IArrayType(false, intType), new IArrayType(false, nullableInt), true),
                Arguments.of(new IArrayType(false, intType), new IArrayType(true, intType), true),
                Arguments.of(new IArrayType(false, new IArrayType(false, intType)),
                        new IArrayType(false, new IArrayType(true, nullableInt)), true),
                Arguments.of(new IArrayType(false, nullableInt), new IArrayType(false, intType), false),
                Arguments.of(new IArrayType(true, intType), new IArrayType(false, intType), false),
                Arguments.of(new IStreamType(intType), new IStreamType(nullableInt), true),
                Arguments.of(new IStreamType(nullableInt), new IStreamType(intType), false),
                Arguments.of(new IArrayType(false, intType), new IStreamType(intType), false),
                // a record: the same fields with the same names and numbers in the same order, and each field type is
                // a subtype of the other field type
                Arguments.of(recordOfA, recordOfNullableA, true),
                Arguments.of(recordOfA, recordOfA.withNullability(true), true),
                Arguments.of(new IRecordType(false, ImmutableList.of(IRecordType.Field.unnamedOf(intType))),
                        new IRecordType(false, ImmutableList.of(IRecordType.Field.unnamedOf(nullableInt))), true),
                Arguments.of(recordOfNullableA, recordOfA, false),
                Arguments.of(recordOfA.withNullability(true), recordOfA, false),
                Arguments.of(recordOfA,
                        new IRecordType(false, ImmutableList.of(IRecordType.Field.of(nullableInt, "b"))), false),
                Arguments.of(recordOfA,
                        new IRecordType(false, ImmutableList.of(IRecordType.Field.of(nullableInt, "a", 1))), false),
                Arguments.of(recordOfA,
                        new IRecordType(false, ImmutableList.of(IRecordType.Field.unnamedOf(nullableInt))), false),
                Arguments.of(recordOfA, new IRecordType(false, ImmutableList.of(IRecordType.Field.of(intType, "a"),
                        IRecordType.Field.of(intType, "b"))), false),
                // a function type is a subtype of another one if it takes each argument that the other one takes, and
                // if its result type is a subtype of the result type of the other one
                Arguments.of(nullableIntToInt, intToNullableInt, true),
                Arguments.of(intToInt, intToInt.withNullability(true), true),
                Arguments.of(intToInt, nullableIntToInt, false),
                Arguments.of(intToNullableInt, intToInt, false),
                Arguments.of(intToInt.withNullability(true), intToInt, false),
                Arguments.of(intToInt, new IFunctionType(false, ImmutableList.of(), intType), false),
                // a meta type: only the same type, because a token names exactly one type
                Arguments.of(new IMetaType(intType), new IMetaType(intType), true),
                Arguments.of(new IMetaType(intType), new IMetaType(nullableInt), false));
    }

    @ParameterizedTest
    @MethodSource("typesAndSubtyping")
    void isSubtypeOfHoldsWhereOnlyNullabilityIsAdded(@Nonnull final IType type, @Nonnull final IType other,
                                                     final boolean expected) {
        assertThat(type.isSubtypeOf(other)).isEqualTo(expected);
    }

    @Test
    void constructorPartOfSubtypeOfExpectedTypeSucceeds() {
        // each fragment accepts an int where it expects an int?: as an argument, an element, a yielded value, a
        // continue, the value of a variable or of a state, and the value of a field
        final IType nullableInt = intType().withNullability(true);
        final IFunctionCallFragment call = new IFunctionCallFragment(new IVariableReferenceFragment("f",
                new IFunctionType(false, ImmutableList.of(nullableInt), intType())), ImmutableList.of(literal42()));
        assertThat(call.arguments()).containsExactly(literal42());
        assertThat(new IArrayConstructorFragment(new IArrayType(false, nullableInt), ImmutableList.of(literal42()))
                .type()).isEqualTo(new IArrayType(false, nullableInt));
        final IBlockFragment yieldsLiteral =
                new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42())));
        assertThat(new IStreamBlockFragment(nullableInt, yieldsLiteral).type()).isEqualTo(new IStreamType(nullableInt));
        assertThat(new IResolvedStreamBlockFragment(nullableInt,
                new IResolvedBlockFragment(yieldsLiteral.statements(), 0), ImmutableList.of()).type())
                .isEqualTo(new IStreamType(nullableInt));
        // the variable, the state, and the record keep their types, which are not the types of their values
        final ILetFragment let = new ILetFragment("x", nullableInt, literal42());
        assertThat(let.type()).isEqualTo(nullableInt);
        assertThat(let.expression().type()).isEqualTo(intType());
        final IConsumeFragment consume = new IConsumeFragment(
                new IVariableReferenceFragment("s", new IStreamType(intType())),
                new IConsumeFragment.State("n", nullableInt, literal42()), new IConsumeFragment.Case("x",
                        new ICheckedBlockFragment(ImmutableList.of(new IContinueFragment(literal42())))), null,
                stoppedCase());
        assertThat(consume.state().orElseThrow().type()).isEqualTo(nullableInt);
        final IResolvedConsumeFragment resolvedConsume = withStateType(resolvedConsumeWithState(), nullableInt);
        assertThat(resolvedConsume.stateType()).contains(nullableInt);
        assertThat(resolvedConsume.initialState().orElseThrow().type()).isEqualTo(intType());
        assertThat(resolvedConsumeWithState().stateType()).contains(intType());
        assertThat(resolvedConsume().stateType()).isEmpty();
        final IRecordConstructorFragment record = new IRecordConstructorFragment(recordOfNullableId(),
                ImmutableList.of(IRecordConstructorFragment.Field.of(literal42(), "id")));
        assertThat(record.type()).isEqualTo(recordOfNullableId());
        assertThat(record.isNullable()).isFalse();
        // without a type of its own, a record constructor has the record type of its fields
        assertThat(new IRecordConstructorFragment(true,
                ImmutableList.of(IRecordConstructorFragment.Field.of(literal42(), "id"))).type())
                .isEqualTo(new IRecordType(true, ImmutableList.of(IRecordType.Field.of(intType(), "id"))));
    }

    @Test
    void constructorPartOfSupertypeOfExpectedTypeFails() {
        // a nullable type is not a subtype of the type that is not nullable, so each fragment that accepts a subtype
        // rejects a supertype
        final IFunctionType intToInt = new IFunctionType(false, ImmutableList.of(intType()), intType());
        assertThatThrownBy(() -> new IFunctionCallFragment(new IVariableReferenceFragment("f", intToInt),
                ImmutableList.of(nullableX()))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IFunctionCallFragment(new IVariableReferenceFragment("f", intToInt),
                ImmutableList.of(literal42(), literal42()))).isInstanceOf(IllegalArgumentException.class);
        final IBlockFragment yieldsNullable =
                new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(nullableX())));
        assertThatThrownBy(() -> new IStreamBlockFragment(intType(), yieldsNullable))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedStreamBlockFragment(intType(),
                new IResolvedBlockFragment(yieldsNullable.statements(), 0), ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class);
        final IVariableReferenceFragment s = new IVariableReferenceFragment("s", new IStreamType(intType()));
        assertThatThrownBy(() -> new IConsumeFragment(s, new IConsumeFragment.State("n", literal42()),
                new IConsumeFragment.Case("x",
                        new ICheckedBlockFragment(ImmutableList.of(new IContinueFragment(nullableX())))), null,
                stoppedCase())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ILetFragment("x", intType(), nullableX()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ILetFragment("x", voidType(), literal42()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IConsumeFragment.State("n", intType(), nullableX()))
                .isInstanceOf(IllegalArgumentException.class);
        // a resolved consume has the type of its state exactly if it has a state
        final IResolvedConsumeFragment consume = resolvedConsumeWithState();
        assertThatThrownBy(() -> new IResolvedConsumeFragment(consume.stream(), null, literal42(), consume.valueCase(),
                null, consume.stoppedCase(), false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedConsumeFragment(consume.stream(), intType(), null,
                resolvedConsume().valueCase(), null, resolvedConsume().stoppedCase(), false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IResolvedConsumeFragment(consume.stream(), intType(), nullableX(),
                consume.valueCase(), null, consume.stoppedCase(), false)).isInstanceOf(IllegalArgumentException.class);
        // the stated type of a record has a field of the same name and number for each field, in order, of a
        // supertype of the type of its value
        final ImmutableList<IRecordConstructorFragment.Field> idField =
                ImmutableList.of(IRecordConstructorFragment.Field.of(nullableX(), "id"));
        assertThatThrownBy(() -> new IRecordConstructorFragment(new IRecordType(false,
                ImmutableList.of(IRecordType.Field.of(intType(), "id"))), idField))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IRecordConstructorFragment(new IRecordType(false,
                ImmutableList.of(IRecordType.Field.of(intType().withNullability(true), "key"))), idField))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IRecordConstructorFragment(new IRecordType(false,
                ImmutableList.of(IRecordType.Field.of(intType().withNullability(true), "id", 1))), idField))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IRecordConstructorFragment(new IRecordType(false, ImmutableList.of()), idField))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructorIllFormedImportFails() {
        // an import of every member names no member and gives no other name, and the names are names
        assertThatThrownBy(() -> new IImportFragment(scanModule(), "range", true, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IImportFragment(scanModule(), null, true, "s"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IImportFragment(scanModule(), "", false, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IImportFragment(scanModule(), "range", false, "a`b"))
                .isInstanceOf(IllegalArgumentException.class);
        final IImportFragment renamed = new IImportFragment(scanModule(), "range", false, "interval");
        assertThat(renamed.module()).isEqualTo(scanModule());
        assertThat(renamed.member()).contains("range");
        assertThat(renamed.alias()).contains("interval");
        assertThat(renamed.importsAllMembers()).isFalse();
    }

    @Test
    void membersOfModuleBlockAreItsStatements() {
        final IOverloadedFunctionBlockFragment id =
                new IOverloadedFunctionBlockFragment(overloadedIdentityOfScan(), ImmutableList.of(intVariantOfScan()));
        final IModuleBlockFragment block = new IModuleBlockFragment(scanModule(),
                ImmutableList.of(rangeOfScan(), new ITypeAliasFragment("key", intType(), scanModule()),
                        countOfScan(), id));
        assertThat(block.module()).isEqualTo(scanModule());
        assertThat(block.members()).containsExactly(rangeOfScan(),
                new ITypeAliasFragment("key", intType(), scanModule()), countOfScan(), id);
        // a declaration that is not a member records no module
        assertThat(rangeDeclaration().module()).isEmpty();
        assertThat(rangeOfScan().module()).contains(scanModule());
    }

    @Test
    void argumentLabelFindsFirstArgumentWithLabel() {
        final IAnnotationFragment annotation = new IAnnotationFragment("java", ImmutableList.of(
                new IAnnotationFragment.Argument(null, "a"), new IAnnotationFragment.Argument("class", "b"),
                new IAnnotationFragment.Argument("class", "c")));
        assertThat(annotation.argument("class")).contains("b");
        assertThat(annotation.argument("method")).isEmpty();
    }

    @Test
    void labelOfParameterIsItsNameUnlessStated() {
        // as in Swift, the label of `x: int` is its name; `to x: int` has the label `to`, and `_ x: int` has none
        assertThat(new IFunctionDefinitionFragment.Parameter("x", intType()).label()).contains("x");
        assertThat(new IFunctionDefinitionFragment.Parameter("to", "x", intType()).label()).contains("to");
        assertThat(new IFunctionDefinitionFragment.Parameter(null, "x", intType()).label()).isEmpty();
        assertThat(new IFunctionDefinitionFragment.Parameter("x", intType()))
                .isEqualTo(new IFunctionDefinitionFragment.Parameter("x", "x", intType()));
    }

    @Test
    void fieldOfFieldAccessIsFieldAtItsOrdinal() {
        final IVariableReferenceFragment r = new IVariableReferenceFragment("r", recordOfIdAndString());
        final IFieldAccessFragment id = new IFieldAccessFragment(r, 0);
        assertThat(id.field()).isEqualTo(IRecordType.Field.of(bigintType(), "id", 1));
        assertThat(id.type()).isEqualTo(bigintType());
        // the ordinal also accesses a field without a name
        final IFieldAccessFragment unnamed = new IFieldAccessFragment(r, 1);
        assertThat(unnamed.record()).isEqualTo(r);
        assertThat(unnamed.ordinal()).isEqualTo(1);
        assertThat(unnamed.field()).isEqualTo(IRecordType.Field.unnamedOf(stringType().withNullability(true)));
        assertThat(unnamed.type()).isEqualTo(stringType().withNullability(true));
    }

    @Test
    void constructorFieldsWithoutNamesSucceeds() {
        // only the named fields of a record must have distinct names, since a field without a name has only its ordinal
        final IRecordType record = new IRecordType(false,
                ImmutableList.of(IRecordType.Field.unnamedOf(intType()), IRecordType.Field.unnamedOf(intType())));
        assertThat(record.fields()).hasSize(2);
    }

    @Test
    void constructorIllFormedSwitchFails() {
        final IEnumType.Value red = colorType().values().get(0);
        final IEnumType.Value green = colorType().values().get(1);
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", colorType());
        final ISwitchFragment.Case redCase = new ISwitchFragment.Case(ImmutableList.of(red), emptyBlock());
        // the value is an enum value that is not nullable
        assertThatThrownBy(() -> new ISwitchFragment(literal42(), ImmutableList.of(redCase), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ISwitchFragment(new IVariableReferenceFragment("c",
                colorType().withNullability(true)), ImmutableList.of(redCase), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        // a switch has a case, and a case names a value
        assertThatThrownBy(() -> new ISwitchFragment(c, ImmutableList.of(), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ISwitchFragment.Case(ImmutableList.of(), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        // the cases name values of the enum type, each at most once
        assertThatThrownBy(() -> new ISwitchFragment(c, ImmutableList.of(new ISwitchFragment.Case(
                ImmutableList.of(new IEnumType.Value("BLUE", 2)), emptyBlock())), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ISwitchFragment(c, ImmutableList.of(redCase, redCase), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        // the cases name every value, or there is a default block, but not both
        assertThatThrownBy(() -> new ISwitchFragment(c, ImmutableList.of(redCase), null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ISwitchFragment(c, ImmutableList.of(new ISwitchFragment.Case(
                ImmutableList.of(red, green), emptyBlock())), emptyBlock()))
                .isInstanceOf(IllegalArgumentException.class);
        // a literal of an enum type is one of the values of that type
        assertThatThrownBy(() -> new ILiteralFragment(new IEnumType.Value("BLUE", 2), colorType()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ILiteralFragment(42, colorType())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void blocksOfSwitchAreCaseBodiesThenDefault() {
        final IBlockFragment first = new ICheckedBlockFragment(ImmutableList.of(literal42()));
        final IBlockFragment second = new ICheckedBlockFragment(ImmutableList.of(new ILiteralFragment(7, intType())));
        final IEnumType.Value red = colorType().values().get(0);
        final IEnumType.Value green = colorType().values().get(1);
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", colorType());
        final ISwitchFragment withDefault = new ISwitchFragment(c,
                ImmutableList.of(new ISwitchFragment.Case(ImmutableList.of(red), first)), second);
        assertThat(withDefault.blocks()).containsExactly(first, second);
        assertThat(withDefault.defaultBlock()).contains(second);
        final ISwitchFragment exhaustive = new ISwitchFragment(c, ImmutableList.of(
                new ISwitchFragment.Case(ImmutableList.of(red), first),
                new ISwitchFragment.Case(ImmutableList.of(green), second)), null);
        assertThat(exhaustive.blocks()).containsExactly(first, second);
        assertThat(exhaustive.defaultBlock()).isEmpty();
        // a switch always runs one of its blocks, so it cannot complete normally if none of them can
        final IBlockFragment returns = new ICheckedBlockFragment(ImmutableList.of(new IReturnFragment(null)));
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new ISwitchFragment(c, ImmutableList.of(
                new ISwitchFragment.Case(ImmutableList.of(red), returns)), returns))).completesNormally()).isFalse();
        assertThat(new ICheckedBlockFragment(ImmutableList.of(new ISwitchFragment(c, ImmutableList.of(
                new ISwitchFragment.Case(ImmutableList.of(red), returns)), emptyBlock()))).completesNormally())
                .isTrue();
    }

    @Test
    void typeOfMetaConstructorIsMetaTypeOfItsTypeArgument() {
        final IMetaConstructorFragment token = new IMetaConstructorFragment(recordOfIdAndString());
        assertThat(token.typeArgument()).isEqualTo(recordOfIdAndString());
        assertThat(token.type()).isEqualTo(new IMetaType(recordOfIdAndString()));
        assertThat(token.type().type()).isEqualTo(recordOfIdAndString());
        assertThat(token.type()).hasToString("meta<record<id(1): bigint, string?>>");
        // a token is never null, and it stands for a type that is not void
        assertThat(token.type().isNullable()).isFalse();
        assertThatThrownBy(() -> new IMetaType(intType()).withNullability(true))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IMetaType(voidType())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IMetaConstructorFragment(voidType())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void typeOfNullableConversionIsTypeOfItsExpressionMadeNullable() {
        final IVariableReferenceFragment x = new IVariableReferenceFragment("x", intType());
        final INullableFragment conversion = new INullableFragment(x);
        assertThat(conversion.expression()).isEqualTo(x);
        assertThat(conversion.type()).isEqualTo(intType().withNullability(true));
        final IRecordConstructorFragment record = new IRecordConstructorFragment(false,
                ImmutableList.of(IRecordConstructorFragment.Field.of(literal42(), "id")));
        assertThat(new INullableFragment(record).type()).isEqualTo(record.type().withNullability(true));
        // the value is not nullable already, and its type can be nullable
        assertThatThrownBy(() -> new INullableFragment(new IVariableReferenceFragment("n", intType().withNullability(
                true)))).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a nullable conversion needs a value whose type is not nullable");
        assertThatThrownBy(() -> new INullableFragment(recordConstructor()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new INullableFragment(new IFunctionCallFragment(new IVariableReferenceFragment("g",
                new IFunctionType(false, ImmutableList.of(), voidType())), ImmutableList.of())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new INullableFragment(new IStreamBlockFragment(intType(),
                new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42()))))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new INullableFragment(new IMetaConstructorFragment(intType())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("a nullable conversion needs a value of a type that can be nullable, which void, a stream "
                        + "type, and a meta type cannot be");
    }

    @Test
    void typeArgumentThatMakesTypeNullableTwiceFails() {
        final IGenericType t = typeParameter("T");
        final IType nullableInt = intType().withNullability(true);
        final String nullableTwice = "a type argument cannot be nullable where its type parameter occurs as T? in "
                + "the types of the function, since that type would be nullable twice";
        // a reference to func foo<T>(x: T?) -> boolean: T can be an int, but not an int?
        final IFunctionDeclarationFragment foo = new IFunctionDeclarationFragment("foo", ImmutableList.of(t),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", t.withNullability(true))),
                booleanType());
        assertThat(new IFunctionReferenceFragment(foo, ImmutableList.of(intType()),
                new IFunctionType(false, ImmutableList.of(nullableInt), booleanType())).typeArguments())
                .containsExactly(intType());
        assertThatThrownBy(() -> new IFunctionReferenceFragment(foo, ImmutableList.of(nullableInt),
                new IFunctionType(false, ImmutableList.of(nullableInt), booleanType())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(nullableTwice);
        // the key of a variant of overloaded func pick<T>(v: T?), and of overloaded func id<T>(v: T), which can be
        // nullable
        final IOverloadedFunctionFragment pick = new IOverloadedFunctionFragment("pick", ImmutableList.of(t),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("v", t.withNullability(true))),
                ImmutableList.of());
        assertThat(new IOverloadedFunctionFragment.Variant(pick, ImmutableList.of(intType())).typeArguments())
                .containsExactly(intType());
        assertThatThrownBy(() -> new IOverloadedFunctionFragment.Variant(pick, ImmutableList.of(nullableInt)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(nullableTwice);
        final IOverloadedFunctionFragment id = new IOverloadedFunctionFragment("id", ImmutableList.of(t),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("v", t)), ImmutableList.of());
        assertThat(new IOverloadedFunctionFragment.Variant(id, ImmutableList.of(nullableInt)).typeArguments())
                .containsExactly(nullableInt);
    }

    @Test
    void typeOfRecordConstructorIsRecordTypeOfItsFields() {
        final IRecordConstructorFragment record = recordConstructor();
        // the types and the names of the fields in order, without field numbers, and the nullability of the constructor
        final IRecordType expectedType = new IRecordType(true, ImmutableList.of(IRecordType.Field.of(intType(), "id"),
                IRecordType.Field.unnamedOf(stringType().withNullability(true))));
        assertThat(record.type()).isEqualTo(expectedType);
        assertThat(record.isNullable()).isTrue();
        assertThat(record.fields().get(0).value()).isEqualTo(literal42());
        assertThat(record.fields().get(0).name()).contains("id");
        assertThat(record.fields().get(1).name()).isEmpty();
        // a field access can read a field of a record constructor that is not nullable
        final IRecordConstructorFragment notNullable = new IRecordConstructorFragment(false, record.fields());
        assertThat(new IFieldAccessFragment(notNullable, 0).type()).isEqualTo(intType());
        assertThatThrownBy(() -> new IFieldAccessFragment(record, 0)).isInstanceOf(IllegalArgumentException.class);
        // the long form of the text writes a record without fields and a record of one field without a name
        assertThat(new IRecordConstructorFragment(false, ImmutableList.of()).type())
                .isEqualTo(new IRecordType(false, ImmutableList.of()));
        assertThat(new IRecordConstructorFragment(false,
                ImmutableList.of(IRecordConstructorFragment.Field.unnamedOf(literal42()))).type())
                .isEqualTo(new IRecordType(false, ImmutableList.of(IRecordType.Field.unnamedOf(intType()))));
        // its type arguments can give a field a number, which the type has
        final IRecordConstructorFragment numbered = new IRecordConstructorFragment(false,
                ImmutableList.of(IRecordConstructorFragment.Field.of(literal42(), "id", 1)));
        assertThat(numbered.fields().get(0).number()).contains(1);
        assertThat(numbered.type())
                .isEqualTo(new IRecordType(false, ImmutableList.of(IRecordType.Field.of(intType(), "id", 1))));
    }

    @Test
    void typeOfExternTypeIsWrittenAsItsName() {
        assertThat(new IExternType(rangeDeclaration(), true)).hasToString("range?");
        assertThat(new IExternType(new ITypeDeclarationFragment("first range", ImmutableList.of(), null), false))
                .hasToString("`first range`");
    }

    @Test
    void stopReasonTypeMirrorsNoNextReasonsOfLimits() {
        // a value for each reason why a cursor stops before its end, of the same name, numbered by its ordinal; the end
        // of a stream is not a stop, so SOURCE_EXHAUSTED has no value
        assertThat(IConsumeFragment.STOP_REASON_TYPE.values()).containsExactlyElementsOf(
                Arrays.stream(RecordCursor.NoNextReason.values())
                        .filter(RecordCursor.NoNextReason::isLimitReached)
                        .map(reason -> new IEnumType.Value(reason.name(), reason.ordinal()))
                        .collect(ImmutableList.toImmutableList()));
        assertThat(IConsumeFragment.STOP_REASON_TYPE).isEqualTo(stopReasonType());
        // a program names the enum by the alias stopReason
        assertThat(IConsumeFragment.STOP_REASON_ALIAS)
                .isEqualTo(new ITypeAliasFragment("stopReason", stopReasonType()));
    }

    @Test
    void blocksOfControlFlowAreTheBlocksInOrder() {
        final IBlockFragment first = new ICheckedBlockFragment(ImmutableList.of(literal42()));
        final IBlockFragment second = new ICheckedBlockFragment(ImmutableList.of(new ILiteralFragment(7, intType())));
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", booleanType());
        assertThat(new IIfFragment(c, first, null).blocks()).containsExactly(first);
        assertThat(new IIfFragment(c, first, second).blocks()).containsExactly(first, second);
        assertThat(new IForFragment("x", new IVariableReferenceFragment("xs", new IArrayType(false, intType())), first)
                .blocks()).containsExactly(first);
        final IVariableReferenceFragment s = new IVariableReferenceFragment("s", new IStreamType(intType()));
        final IConsumeFragment.Case stopped = stoppedCase();
        assertThat(new IConsumeFragment(s, new IConsumeFragment.Case("x", first), null, stopped).blocks())
                .containsExactly(first, stopped.body());
        assertThat(new IConsumeFragment(s, new IConsumeFragment.Case("x", first),
                new IConsumeFragment.Case(null, second), stopped).blocks())
                .containsExactly(first, second, stopped.body());
    }

    /**
     * Returns bodies of stopped cases that end with a yield break on every path.
     */
    @Nonnull
    static Stream<IBlockFragment> stoppedCaseBodiesEndingWithYieldBreak() {
        final IYieldBreakFragment stop =
                new IYieldBreakFragment(new IVariableReferenceFragment("reason", stopReasonType()));
        final IYieldBreakFragment end = new IYieldBreakFragment(null);
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", booleanType());
        final IBlockFragment elseIf = new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c,
                new ICheckedBlockFragment(ImmutableList.of(end)), new ICheckedBlockFragment(ImmutableList.of(stop)))));
        return Stream.of(
                // a yield break with a reason stops the stream block, and one without a reason ends its stream
                new ICheckedBlockFragment(ImmutableList.of(stop)),
                new ICheckedBlockFragment(ImmutableList.of(end)),
                // what comes before the yield break does not matter
                new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42()), stop)),
                // both blocks of an if end with a yield break, also those of an else if
                new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c,
                        new ICheckedBlockFragment(ImmutableList.of(stop)),
                        new ICheckedBlockFragment(ImmutableList.of(end))))),
                new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c,
                        new ICheckedBlockFragment(ImmutableList.of(stop)), elseIf))),
                // a consume whose end case ends with a yield break: its stopped case does too, and its value case
                // returns to its loop
                new ICheckedBlockFragment(ImmutableList.of(consumeOfT(new IConsumeFragment.Case(null,
                        new ICheckedBlockFragment(ImmutableList.of(stop)))))));
    }

    @ParameterizedTest
    @MethodSource("stoppedCaseBodiesEndingWithYieldBreak")
    void constructorStoppedCaseEndingWithYieldBreakSucceeds(@Nonnull final IBlockFragment body) {
        final IConsumeFragment.Case stoppedCase = new IConsumeFragment.Case("reason", body);
        assertThat(new IConsumeFragment(new IVariableReferenceFragment("s", new IStreamType(intType())),
                new IConsumeFragment.Case("x", emptyBlock()), null, stoppedCase).stoppedCase()).isSameAs(stoppedCase);
    }

    /**
     * Returns bodies of stopped cases with a path that does not end with a yield break.
     */
    @Nonnull
    static Stream<IBlockFragment> stoppedCaseBodiesCompletingNormally() {
        final IYieldBreakFragment stop =
                new IYieldBreakFragment(new IVariableReferenceFragment("reason", stopReasonType()));
        final IVariableReferenceFragment c = new IVariableReferenceFragment("c", booleanType());
        return Stream.of(
                emptyBlock(),
                new ICheckedBlockFragment(ImmutableList.of(new IYieldFragment(literal42()))),
                // an if without an else, or with an else that completes normally
                new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c,
                        new ICheckedBlockFragment(ImmutableList.of(stop)), null))),
                new ICheckedBlockFragment(ImmutableList.of(new IIfFragment(c,
                        new ICheckedBlockFragment(ImmutableList.of(stop)), emptyBlock()))),
                // a for loop completes normally after its last element
                new ICheckedBlockFragment(ImmutableList.of(new IForFragment("x",
                        new IVariableReferenceFragment("xs", new IArrayType(false, intType())),
                        new ICheckedBlockFragment(ImmutableList.of(stop))))),
                // a consume leaves its loop at the end of its stream, without an end case or after one that completes
                // normally
                new ICheckedBlockFragment(ImmutableList.of(consumeOfT(null))),
                new ICheckedBlockFragment(ImmutableList.of(consumeOfT(new IConsumeFragment.Case(null, emptyBlock())))),
                // the yield breaks of a stream block end or stop the stream of that stream block
                new ICheckedBlockFragment(ImmutableList.of(new IStreamBlockFragment(intType(),
                        new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null)))))));
    }

    @ParameterizedTest
    @MethodSource("stoppedCaseBodiesCompletingNormally")
    void constructorStoppedCaseCompletingNormallyFails(@Nonnull final IBlockFragment body) {
        // the reason of a stop has to be communicated outward, so every path through the stopped case ends with a yield
        // break
        assertThatThrownBy(() -> new IConsumeFragment(new IVariableReferenceFragment("s", new IStreamType(intType())),
                new IConsumeFragment.Case("x", emptyBlock()), null, new IConsumeFragment.Case("reason", body)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Returns the arguments of {@link #equalsAndHashCodeCopiesAreEqualWithPinnedHashCode}: two fragments that
     * {@code builder} builds one after the other, which are equal but share no parts, and the hash code they must have.
     */
    @Nonnull
    private static Arguments pinned(@Nonnull final Supplier<IFragment> builder, final int expectedHashCode) {
        return Arguments.of(builder.get(), builder.get(), expectedHashCode);
    }

    /**
     * Returns the token type of the member {@code int} of the regular union {@code int | boolean}.
     */
    @Nonnull
    private static ITagType intOrBooleanTag() {
        return new ITagType(IUnionType.regular(false, ImmutableList.of(intType(), booleanType())), intType());
    }

    /**
     * Returns the tagged union {@code union<enum<A = 0, B = 1>> { .A: int, .B: boolean }}.
     */
    @Nonnull
    private static IUnionType abUnion() {
        return IUnionType.tagged(false, abEnum(), ImmutableList.of(
                new IUnionType.Member(new IEnumType.Value("A", 0), intType()),
                new IUnionType.Member(new IEnumType.Value("B", 1), booleanType())));
    }

    /**
     * Returns the enum type {@code enum<A = 0, B = 1>}.
     */
    @Nonnull
    private static IEnumType abEnum() {
        return new IEnumType(false, ImmutableList.of(new IEnumType.Value("A", 0), new IEnumType.Value("B", 1)));
    }

    @Nonnull
    private static IPrimitiveType intType() {
        return new IPrimitiveType(IPrimitiveType.Kind.INT, false);
    }

    @Nonnull
    private static IPrimitiveType booleanType() {
        return new IPrimitiveType(IPrimitiveType.Kind.BOOLEAN, false);
    }

    /**
     * Returns a type equal to {@code stopReason} that shares no parts with {@link IConsumeFragment#STOP_REASON_TYPE}.
     */
    @Nonnull
    private static IEnumType stopReasonType() {
        return new IEnumType(false, ImmutableList.of(new IEnumType.Value("RETURN_LIMIT_REACHED", 1),
                new IEnumType.Value("TIME_LIMIT_REACHED", 2), new IEnumType.Value("SCAN_LIMIT_REACHED", 3),
                new IEnumType.Value("BYTE_LIMIT_REACHED", 4)));
    }

    @Nonnull
    private static IPrimitiveType bigintType() {
        return new IPrimitiveType(IPrimitiveType.Kind.BIGINT, false);
    }

    @Nonnull
    private static IPrimitiveType stringType() {
        return new IPrimitiveType(IPrimitiveType.Kind.STRING, false);
    }

    @Nonnull
    private static IPrimitiveType voidType() {
        return new IPrimitiveType(IPrimitiveType.Kind.VOID, false);
    }

    @Nonnull
    private static IGenericType typeParameter(@Nonnull final String name) {
        return new IGenericType(name, false);
    }

    @Nonnull
    private static IBlockFragment emptyBlock() {
        return new ICheckedBlockFragment(ImmutableList.of());
    }

    /**
     * Returns {@code func id<T>(x: T) -> T { x }}.
     */
    @Nonnull
    private static IFunctionDefinitionFragment identityFunction() {
        return new IFunctionDefinitionFragment("id", ImmutableList.of(typeParameter("T")),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", typeParameter("T"))),
                typeParameter("T"),
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x", typeParameter("T"))))));
    }

    /**
     * Returns the reference to {@code id} in {@code id(42)}, with the type argument {@code int}.
     */
    @Nonnull
    private static IFunctionReferenceFragment identityReference() {
        return new IFunctionReferenceFragment(identityFunction(), ImmutableList.of(intType()),
                new IFunctionType(false, ImmutableList.of(intType()), intType()));
    }

    /**
     * Returns the member {@code func next(x: int) -> int { x }} of {@code module scan} in {@code package com.apple},
     * see {@link #member}.
     */
    @Nonnull
    private static IFunctionDefinitionFragment memberDefinition() {
        return member("next", "scan");
    }

    /**
     * Returns {@code func <module>.<name>(x: int) -> int { x }} in {@code package com.apple}: a member of a module,
     * which references name by its identity.
     */
    @Nonnull
    private static IFunctionDefinitionFragment member(@Nonnull final String name, @Nonnull final String module) {
        return new IFunctionDefinitionFragment(name, ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", intType())), intType(),
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x", intType())))),
                ImmutableList.of(), null, new IModuleFragment(module, ImmutableList.of(),
                        new IPackageStatementFragment(ImmutableList.of("com", "apple"), ImmutableList.of())));
    }

    /**
     * Returns the identity of {@link #memberDefinition()}: the module {@code com.apple.scan} and the name
     * {@code next}.
     */
    @Nonnull
    private static IFunctionIdentityFragment memberIdentity() {
        return IFunctionIdentityFragment.of(memberDefinition());
    }

    /**
     * Returns the reference to {@link #memberDefinition()} by its identity.
     */
    @Nonnull
    private static IFunctionReferenceFragment memberReference() {
        return referenceByIdentity(memberDefinition());
    }

    /**
     * Returns a reference by identity to a function without type parameters, with the signature of the function.
     */
    @Nonnull
    private static IFunctionReferenceFragment referenceByIdentity(@Nonnull final IFunctionDefinitionFragment function) {
        return new IFunctionReferenceFragment(IFunctionIdentityFragment.of(function), function.typeParameters(),
                function.parameters(), function.resultType(), ImmutableList.of(), function.type());
    }

    /**
     * Returns the program {@code let y = scan.next(42)}, whose table of definitions has {@link #memberDefinition()}.
     */
    @Nonnull
    private static IProgramFragment programWithDefinitions() {
        return new IProgramFragment(ImmutableList.of(new ILetFragment("y",
                        new IFunctionCallFragment(memberReference(), ImmutableList.of(literal42())))),
                ImmutableMap.of(memberIdentity(), memberDefinition()));
    }

    /**
     * Returns {@code variant func id<T>(x: T) -> T { x }} of an overloaded function {@code id<T>(x: T)} for a type.
     */
    @Nonnull
    private static IFunctionDefinitionFragment variantOf(@Nonnull final IOverloadedFunctionFragment id,
                                                         @Nonnull final IType type) {
        return new IFunctionDefinitionFragment("id", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", type)), type,
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x", type)))),
                ImmutableList.of(), new IOverloadedFunctionFragment.Variant(id, ImmutableList.of(type)));
    }

    /**
     * Returns the template {@code func same<T>(a: T, b: T) -> boolean}, outside a module, without template instances.
     */
    @Nonnull
    private static IFunctionTemplateFragment sameTemplate() {
        return template("same", null);
    }

    /**
     * Returns a template {@code func name<T>(a: T, b: T) -> boolean}, without template instances.
     *
     * @param name the name of the template
     * @param module the module of the template, or {@code null} for a template outside a module
     */
    @Nonnull
    private static IFunctionTemplateFragment template(@Nonnull final String name,
                                                      @Nullable final IModuleFragment module) {
        return new IFunctionTemplateFragment(name, ImmutableList.of(typeParameter("T")),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("a", typeParameter("T")),
                        new IFunctionDefinitionFragment.Parameter("b", typeParameter("T"))),
                booleanType(), ImmutableList.of(), null, module, typeArguments -> {
                    throw new UnsupportedOperationException("the template of the test has no instances");
                });
    }

    /**
     * Returns {@code overloaded func id<T>(x: T)}.
     */
    @Nonnull
    private static IOverloadedFunctionFragment overloadedIdentity() {
        return new IOverloadedFunctionFragment("id", ImmutableList.of(typeParameter("T")),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", typeParameter("T"))),
                ImmutableList.of());
    }

    /**
     * Returns the variant part of the variant {@code id<int>} of {@link #overloadedIdentity()}.
     */
    @Nonnull
    private static IOverloadedFunctionFragment.Variant intVariant() {
        return new IOverloadedFunctionFragment.Variant(overloadedIdentity(), ImmutableList.of(intType()));
    }

    /**
     * Returns the variant {@code variant <int> -> int { x }} of {@link #overloadedIdentity()}.
     */
    @Nonnull
    private static IFunctionDefinitionFragment intVariantDefinition() {
        return new IFunctionDefinitionFragment("id", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", intType())), intType(),
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x", intType())))),
                ImmutableList.of(), intVariant());
    }

    /**
     * Returns {@code @java("com.apple.foundationdb.record.ir")}.
     */
    @Nonnull
    private static IAnnotationFragment javaPackageAnnotation() {
        return new IAnnotationFragment("java",
                ImmutableList.of(new IAnnotationFragment.Argument(null, "com.apple.foundationdb.record.ir")));
    }

    /**
     * Returns {@code @java("com.apple.foundationdb.record.ir") package abc}.
     */
    @Nonnull
    private static IPackageStatementFragment abcPackage() {
        return new IPackageStatementFragment(ImmutableList.of("abc"), ImmutableList.of(javaPackageAnnotation()));
    }

    /**
     * Returns {@code @java(class: "com.apple.foundationdb.record.TupleRange") extern type range} in the package
     * {@code abc}.
     */
    @Nonnull
    private static ITypeDeclarationFragment rangeDeclaration() {
        return new ITypeDeclarationFragment("range", ImmutableList.of(new IAnnotationFragment("java", ImmutableList.of(
                new IAnnotationFragment.Argument("class", "com.apple.foundationdb.record.TupleRange")))), abcPackage());
    }

    /**
     * Returns {@code module scan} in the package {@code abc}.
     */
    @Nonnull
    private static IModuleFragment scanModule() {
        return new IModuleFragment("scan", ImmutableList.of(), abcPackage());
    }

    /**
     * Returns {@code extern type range} as a member of {@link #scanModule()}.
     */
    @Nonnull
    private static ITypeDeclarationFragment rangeOfScan() {
        return new ITypeDeclarationFragment("range", ImmutableList.of(), abcPackage(), scanModule());
    }

    /**
     * Returns {@code extern func count(r: range) -> bigint} as a member of {@link #scanModule()}, for the member
     * {@link #rangeOfScan()}.
     */
    @Nonnull
    private static IFunctionDeclarationFragment countOfScan() {
        return new IFunctionDeclarationFragment("count", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("r", new IExternType(rangeOfScan(), false))),
                bigintType(), ImmutableList.of(), abcPackage(), null, scanModule());
    }

    /**
     * Returns {@code overloaded func id<T>(x: T)} as a member of {@link #scanModule()}.
     */
    @Nonnull
    private static IOverloadedFunctionFragment overloadedIdentityOfScan() {
        return new IOverloadedFunctionFragment("id", ImmutableList.of(typeParameter("T")),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", typeParameter("T"))),
                ImmutableList.of(), scanModule());
    }

    /**
     * Returns the variant {@code variant <int> -> int { x }} of {@link #overloadedIdentityOfScan()}, a member of
     * {@link #scanModule()}.
     */
    @Nonnull
    private static IFunctionDefinitionFragment intVariantOfScan() {
        return new IFunctionDefinitionFragment("id", ImmutableList.of(),
                ImmutableList.of(new IFunctionDefinitionFragment.Parameter("x", intType())), intType(),
                new ICheckedBlockFragment(ImmutableList.of(
                        new IReturnFragment(new IVariableReferenceFragment("x", intType())))),
                ImmutableList.of(), new IOverloadedFunctionFragment.Variant(overloadedIdentityOfScan(),
                        ImmutableList.of(intType())), scanModule());
    }

    @Nonnull
    private static ILiteralFragment literal42() {
        return new ILiteralFragment(42, intType());
    }

    /**
     * Returns {@code record<id(1): bigint, string?>}, a record with a named field at ordinal 0 and a field without a
     * name at ordinal 1.
     */
    @Nonnull
    private static IRecordType recordOfIdAndString() {
        return new IRecordType(false, ImmutableList.of(IRecordType.Field.of(bigintType(), "id", 1),
                IRecordType.Field.unnamedOf(stringType().withNullability(true))));
    }

    /**
     * Returns {@code #record(n: 42, repeat each (id: 42))}, a concatenation of one field and of the fields of a
     * record.
     */
    @Nonnull
    private static IRecordConcatenationFragment recordConcatenation() {
        return new IRecordConcatenationFragment(ImmutableList.of(
                IRecordConcatenationFragment.Part.field(literal42(), Optional.of("n")),
                IRecordConcatenationFragment.Part.fieldsOf(new IRecordConstructorFragment(false,
                        ImmutableList.of(IRecordConstructorFragment.Field.of(literal42(), "id"))))));
    }

    /**
     * Returns {@code (id: 42, null)} as a nullable record of type {@code record<id: int, string?>?}, whose second field
     * has no name.
     */
    @Nonnull
    private static IRecordConstructorFragment recordConstructor() {
        return new IRecordConstructorFragment(true, ImmutableList.of(
                IRecordConstructorFragment.Field.of(literal42(), "id"),
                IRecordConstructorFragment.Field.unnamedOf(new ILiteralFragment(null,
                        stringType().withNullability(true)))));
    }

    /**
     * Returns {@code case .stopped(reason): yield break}, a stopped case that ends the stream.
     */
    @Nonnull
    private static IConsumeFragment.Case stoppedCase() {
        return new IConsumeFragment.Case("reason",
                new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(null))));
    }

    /**
     * Returns a resolved consume without a state, of a stream in slot 0: its value case is empty, and its stopped case
     * passes on the reason in its slot 0.
     */
    @Nonnull
    private static IResolvedConsumeFragment resolvedConsume() {
        return new IResolvedConsumeFragment(new IResolvedLocalReferenceFragment(new IStreamType(intType()), 0, 0), null,
                new IResolvedBlockFragment(ImmutableList.of(), 1), null, resolvedStoppedCase(0));
    }

    /**
     * Returns a resolved consume with a state, of a stream in slot 0: its value case continues with 42, and its
     * stopped case passes on the reason in its slot 1, after the state.
     */
    @Nonnull
    private static IResolvedConsumeFragment resolvedConsumeWithState() {
        return new IResolvedConsumeFragment(new IResolvedLocalReferenceFragment(new IStreamType(intType()), 0, 0),
                literal42(), new IResolvedBlockFragment(ImmutableList.of(new IContinueFragment(literal42())), 2), null,
                resolvedStoppedCase(1));
    }

    /**
     * Returns a resolved consume with the parts of another resolved consume with a state, and with a state of the
     * given type.
     */
    @Nonnull
    private static IResolvedConsumeFragment withStateType(@Nonnull final IResolvedConsumeFragment consume,
                                                          @Nonnull final IType stateType) {
        return new IResolvedConsumeFragment(consume.stream(), stateType, consume.initialState().orElseThrow(),
                consume.valueCase(), consume.endCase().orElse(null), consume.stoppedCase(), consume.isGuarded());
    }

    /**
     * Returns {@code record<id: int?>}, the stated type of the record constructors of the tests whose field has a value
     * of type {@code int}.
     */
    @Nonnull
    private static IRecordType recordOfNullableId() {
        return new IRecordType(false, ImmutableList.of(IRecordType.Field.of(intType().withNullability(true), "id")));
    }

    /**
     * Returns the block of a resolved stopped case that passes on the reason in a slot of the case.
     */
    @Nonnull
    private static IResolvedBlockFragment resolvedStoppedCase(final int reasonSlot) {
        return new IResolvedBlockFragment(ImmutableList.of(new IYieldBreakFragment(
                new IResolvedLocalReferenceFragment(stopReasonType(), 0, reasonSlot))), reasonSlot + 1);
    }

    /**
     * Returns {@code enum<RED = 0, GREEN = 1>}.
     */
    @Nonnull
    private static IEnumType colorType() {
        return new IEnumType(false, ImmutableList.of(new IEnumType.Value("RED", 0), new IEnumType.Value("GREEN", 1)));
    }

    /**
     * Returns {@code switch c { case .RED: default: }} for {@code c} of {@link #colorType()}.
     */
    @Nonnull
    private static ISwitchFragment colorSwitch() {
        return new ISwitchFragment(new IVariableReferenceFragment("c", colorType()), ImmutableList.of(
                new ISwitchFragment.Case(ImmutableList.of(new IEnumType.Value("RED", 0)), emptyBlock())), emptyBlock());
    }

    /**
     * Returns {@code r} as a nullable {@code record<id(1): bigint, string?>}, the record of the nullable field accesses
     * of the tests.
     */
    @Nonnull
    private static IVariableReferenceFragment nullableR() {
        return new IVariableReferenceFragment("r", recordOfIdAndString().withNullability(true));
    }

    /**
     * Returns {@code x} as a nullable int, the value of the optional bindings of the tests.
     */
    @Nonnull
    private static IVariableReferenceFragment nullableX() {
        return new IVariableReferenceFragment("x", intType().withNullability(true));
    }

    /**
     * Returns a consume of the stream {@code t} with the given end case, whose value case has no statements, and whose
     * stopped case stops for the reason of the stop of {@code t}.
     */
    @Nonnull
    private static IConsumeFragment consumeOfT(@Nullable final IConsumeFragment.Case endCase) {
        return new IConsumeFragment(new IVariableReferenceFragment("t", new IStreamType(intType())),
                new IConsumeFragment.Case("y", emptyBlock()), endCase,
                new IConsumeFragment.Case("other", new ICheckedBlockFragment(ImmutableList.of(new IYieldBreakFragment(
                        new IVariableReferenceFragment("other", stopReasonType()))))));
    }
}
