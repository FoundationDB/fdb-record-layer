/*
 * FrlIrPrinter.java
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

import com.apple.foundationdb.record.ir.fragments.IArrayConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.ILetFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueFragment;
import com.apple.foundationdb.record.ir.fragments.IAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IBlockStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IContinueLoopFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConcatenationFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedAssignmentFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedVarFragment;
import com.apple.foundationdb.record.ir.fragments.IVarFragment;
import com.apple.foundationdb.record.ir.fragments.IWhileFragment;
import com.apple.foundationdb.record.ir.fragments.IEnumType;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IExpressionVisitor;
import com.apple.foundationdb.record.ir.fragments.IFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.IForFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IIfFragment;
import com.apple.foundationdb.record.ir.fragments.IIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IImportFragment;
import com.apple.foundationdb.record.ir.fragments.ILiteralFragment;
import com.apple.foundationdb.record.ir.fragments.IMetaConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.INarrowingFragment;
import com.apple.foundationdb.record.ir.fragments.IUnionConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagsConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.ITagConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFieldAccessFragment;
import com.apple.foundationdb.record.ir.fragments.INullableFragment;
import com.apple.foundationdb.record.ir.fragments.IPackageStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordConstructorFragment;
import com.apple.foundationdb.record.ir.fragments.IRecordType;
import com.apple.foundationdb.record.ir.fragments.IResolvedLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedCaptureReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedClosureFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedConsumeFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedForFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedIfLetFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedLocalReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IResolvedStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IReturnFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementVisitor;
import com.apple.foundationdb.record.ir.fragments.IStreamBlockFragment;
import com.apple.foundationdb.record.ir.fragments.ISubscriptFragment;
import com.apple.foundationdb.record.ir.fragments.ISwitchFragment;
import com.apple.foundationdb.record.ir.fragments.IType;
import com.apple.foundationdb.record.ir.fragments.ITypeAliasFragment;
import com.apple.foundationdb.record.ir.fragments.IVariableReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldBreakFragment;
import com.apple.foundationdb.record.ir.fragments.IYieldFragment;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Prints a program as FRL-IR text, for a person to read. It prints a checked program as the text writes it, with the
 * names of its variables. A resolved program has no names of variables, so it prints with the addresses that
 * resolution gives to its variables:
 * <ul>
 *     <li>{@code {s}} declares the variable in slot {@code s} of its block, as in {@code let {2} = 5}.</li>
 *     <li>{@code {d:s}} reads slot {@code s} of the block that is {@code d} blocks out. The block of the reference is
 *     0 blocks out.</li>
 *     <li>{@code {cI}} reads capture {@code I} of the current closure or stream block.</li>
 *     <li>A comment on the first line of a block gives the number of its slots. The comment of a closure or a stream
 *     block also gives its captures. Each capture is a reference in the block that creates the closure.</li>
 * </ul>
 * The text of a resolved program does not parse, because of these addresses. A declaration of a checked program prints
 * as a comment of one line, because it does not run. A resolved program has no declarations.
 */
public final class FrlIrPrinter {
    private static final String INDENT = "    ";

    @Nonnull
    private final StatementPrinter statementPrinter = new StatementPrinter();
    @Nonnull
    private final ExpressionPrinter expressionPrinter = new ExpressionPrinter();
    /**
     * The number of blocks around the current statement, for the indentation.
     */
    private int depth;
    /**
     * The slot of the next {@code let} of the current block.
     */
    private int nextSlot;
    /**
     * The table of definitions of the program, which has the definition of each template instance that a reference
     * names by its identity, see {@link IProgramFragment#definitions()}.
     */
    @Nonnull
    private final Map<IFunctionIdentityFragment, IFunctionDefinitionFragment> definitions;

    private FrlIrPrinter(@Nonnull final Map<IFunctionIdentityFragment, IFunctionDefinitionFragment> definitions) {
        this.definitions = definitions;
    }

    /**
     * Prints a checked program, for example a lowered program.
     *
     * @param program the program
     * @return the text of the program
     */
    @Nonnull
    public static String print(@Nonnull final IProgramFragment program) {
        return new FrlIrPrinter(program.definitions()).statements(program.statements(), 0);
    }

    /**
     * Prints a resolved program, with the addresses of its variables.
     *
     * @param program the program
     * @return the text of the program
     */
    @Nonnull
    public static String print(@Nonnull final IResolvedProgramFragment program) {
        return "// program: " + slots(program.slotCount()) + "\n"
                + new FrlIrPrinter(ImmutableMap.of()).statements(program.statements(), 0);
    }

    /**
     * Prints the statements of a block, each on its own line. The variables that the construct of the block binds
     * take the first slots, so the first {@code let} of the block gets the slot after them.
     */
    @Nonnull
    private String statements(@Nonnull final List<IStatementFragment> statements, final int boundCount) {
        final int enclosingNextSlot = nextSlot;
        nextSlot = boundCount;
        final StringBuilder text = new StringBuilder();
        for (final IStatementFragment statement : statements) {
            text.append(INDENT.repeat(depth)).append(statement.accept(statementPrinter)).append('\n');
        }
        nextSlot = enclosingNextSlot;
        return text.toString();
    }

    /**
     * Prints the statements of a block one level deeper than the current statement.
     */
    @Nonnull
    private String indented(@Nonnull final IBlockFragment block, final int boundCount) {
        depth++;
        final String text = statements(block.statements(), boundCount);
        depth--;
        return text;
    }

    /**
     * Prints a block in braces, with the note of the block on the line of the opening brace.
     */
    @Nonnull
    private String block(@Nonnull final IBlockFragment block, final int boundCount) {
        return "{" + note(block, ImmutableList.of()) + "\n" + indented(block, boundCount) + INDENT.repeat(depth) + "}";
    }

    /**
     * Prints a case of a switch or a consume: its label, the note of its block, and its statements one level deeper.
     */
    @Nonnull
    private String caseOf(@Nonnull final String label, @Nonnull final IBlockFragment body, final int boundCount) {
        return INDENT.repeat(depth) + "case " + label + ":" + note(body, ImmutableList.of()) + "\n"
                + indented(body, boundCount);
    }

    /**
     * Returns the comment for the first line of a resolved block: the number of its slots, and the captures of the
     * closure or stream block that the block is the body of. A checked block has no comment.
     */
    @Nonnull
    private String note(@Nonnull final IBlockFragment block, @Nonnull final List<IResolvedReferenceFragment> captures) {
        if (!(block instanceof IResolvedBlockFragment resolvedBlock)) {
            return "";
        }
        final String note = "  // " + slots(resolvedBlock.slotCount());
        return captures.isEmpty()
                ? note
                : note + ", captures: " + captures.stream().map(this::expression).collect(Collectors.joining(", "));
    }

    @Nonnull
    private static String slots(final int slotCount) {
        return slotCount + (slotCount == 1 ? " slot" : " slots");
    }

    /**
     * Returns the address of a variable that a resolved construct or a resolved {@code let} declares: its slot.
     */
    @Nonnull
    private static String slot(final int slot) {
        return "{" + slot + "}";
    }

    @Nonnull
    private String expression(@Nonnull final IExpressionFragment expression) {
        return expression.accept(expressionPrinter);
    }

    @Nonnull
    private String expressions(@Nonnull final List<IExpressionFragment> expressions) {
        return expressions.stream().map(this::expression).collect(Collectors.joining(", "));
    }

    /**
     * Prints a closure of either kind, whose parameters the caller prints: with their names, or with their slots.
     */
    @Nonnull
    private String closure(@Nonnull final List<String> parameters, @Nonnull final IType resultType,
                           @Nonnull final IBlockFragment body,
                           @Nonnull final List<IResolvedReferenceFragment> captures) {
        return "{ (" + String.join(", ", parameters) + ") -> " + resultType + " in" + note(body, captures) + "\n"
                + indented(body, parameters.size()) + INDENT.repeat(depth) + "}";
    }

    @Nonnull
    private String streamBlock(@Nonnull final IBlockFragment body,
                               @Nonnull final List<IResolvedReferenceFragment> captures) {
        return "stream {" + note(body, captures) + "\n" + indented(body, 0) + INDENT.repeat(depth) + "}";
    }

    @Nonnull
    private static String functionName(@Nonnull final IFunctionFragment function) {
        return function.module().map(module -> module.name() + ".").orElse("") + function.name();
    }

    @Nonnull
    private static String typeArguments(@Nonnull final List<? extends IType> typeArguments) {
        return typeArguments.isEmpty()
                ? ""
                : typeArguments.stream().map(IType::toString).collect(Collectors.joining(", ", "<", ">"));
    }

    @Nonnull
    private static String fieldName(@Nonnull final IRecordType.Field field, final int ordinal) {
        return field.name().orElse(String.valueOf(ordinal));
    }

    @Nonnull
    private static String literal(@Nonnull final ILiteralFragment literal) {
        final Object value = literal.value();
        if (value == null) {
            return "null";
        }
        if (value instanceof String string) {
            return '"' + string.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
        }
        if (value instanceof IEnumType.Value enumValue) {
            return "." + enumValue.name();
        }
        return value.toString();
    }

    @Nonnull
    private static String declaration(@Nonnull final IStatementFragment declaration) {
        if (declaration instanceof IPackageStatementFragment packageStatement) {
            return "package " + String.join(".", packageStatement.name());
        }
        if (declaration instanceof IImportFragment anImport) {
            final String member = anImport.member()
                    .map(name -> "." + name)
                    .orElse(anImport.importsAllMembers() ? ".*" : "");
            return "import " + String.join(".", anImport.module().fullyQualifiedName()) + member
                    + anImport.alias().map(alias -> " as " + alias).orElse("");
        }
        if (declaration instanceof ITypeAliasFragment typeAlias) {
            return "typealias " + typeAlias.name() + typeArguments(typeAlias.typeParameters()) + " = "
                    + typeAlias.type();
        }
        if (declaration instanceof IFunctionFragment function) {
            return (function instanceof IFunctionDeclarationFragment ? "extern func " : "func ")
                    + functionName(function) + typeArguments(function.typeParameters())
                    + function.parameters()
                            .stream()
                            .map(FrlIrPrinter::parameter)
                            .collect(Collectors.joining(", ", "(", ")"))
                    // a template that does not state its result type has a result type for each template instance
                    + (IFunctionTemplateFragment.isInferredResultType(function.resultType())
                            ? ""
                            : " -> " + function.resultType());
        }
        return declaration.getClass().getSimpleName();
    }

    /**
     * Prints a parameter of a function as the text declares it: {@code x: int} if its label is its name,
     * {@code to x: int} if it has another label, and {@code _ x: int} if it has no label.
     */
    @Nonnull
    private static String parameter(@Nonnull final IFunctionDefinitionFragment.Parameter parameter) {
        final String label = parameter.label().orElse("_");
        return (label.equals(parameter.name()) ? "" : label + " ") + parameter.name() + ": " + parameter.type();
    }

    private final class StatementPrinter implements IStatementVisitor<String> {
        @Override
        public String visitExpression(@Nonnull final IExpressionFragment expression) {
            return expression(expression);
        }

        @Override
        public String visitLet(@Nonnull final ILetFragment let) {
            // the text states the type of the variable only where the expression has another type
            final String type = let.type().equals(let.expression().type())
                    ? ""
                    : ": " + let.type();
            return "let " + let.name() + type + " = " + expression(let.expression());
        }

        @Override
        public String visitResolvedLet(@Nonnull final IResolvedLetFragment let) {
            final String value = expression(let.expression());
            return "let " + slot(nextSlot++) + " = " + value;
        }

        @Override
        public String visitVar(@Nonnull final IVarFragment var) {
            final String type = var.type().equals(var.expression().type()) ? "" : ": " + var.type();
            return "var " + var.name() + type + " = " + expression(var.expression());
        }

        @Override
        public String visitResolvedVar(@Nonnull final IResolvedVarFragment var) {
            final String value = expression(var.expression());
            return "var " + slot(nextSlot++) + " = " + value;
        }

        @Override
        public String visitAssignment(@Nonnull final IAssignmentFragment assignment) {
            return assignment.name() + " = " + expression(assignment.expression());
        }

        @Override
        public String visitResolvedAssignment(@Nonnull final IResolvedAssignmentFragment assignment) {
            return expression(assignment.target()) + " = " + expression(assignment.expression());
        }

        @Override
        public String visitWhile(@Nonnull final IWhileFragment loop) {
            return "while " + expression(loop.condition()) + " " + block(loop.body(), 0);
        }

        @Override
        public String visitBlockStatement(@Nonnull final IBlockStatementFragment blockStatement) {
            return "do " + block(blockStatement.block(), 0);
        }

        @Override
        public String visitBreak(@Nonnull final IBreakFragment aBreak) {
            return "break";
        }

        @Override
        public String visitContinueLoop(@Nonnull final IContinueLoopFragment aContinue) {
            return "continue";
        }

        @Override
        public String visitIf(@Nonnull final IIfFragment anIf) {
            return "if " + expression(anIf.condition()) + " " + block(anIf.thenBlock(), 0)
                    + anIf.elseBlock().map(elseBlock -> " else " + block(elseBlock, 0)).orElse("");
        }

        @Override
        public String visitIfLet(@Nonnull final IIfLetFragment ifLet) {
            return "if let " + ifLet.variable() + " = " + expression(ifLet.value()) + " " + block(ifLet.thenBlock(), 1)
                    + ifLet.elseBlock().map(elseBlock -> " else " + block(elseBlock, 0)).orElse("");
        }

        @Override
        public String visitResolvedIfLet(@Nonnull final IResolvedIfLetFragment ifLet) {
            return "if let " + slot(0) + " = " + expression(ifLet.value()) + " " + block(ifLet.thenBlock(), 1)
                    + ifLet.elseBlock().map(elseBlock -> " else " + block(elseBlock, 0)).orElse("");
        }

        @Override
        public String visitSwitch(@Nonnull final ISwitchFragment aSwitch) {
            final StringBuilder text = new StringBuilder("switch ").append(expression(aSwitch.value())).append(" {\n");
            depth++;
            for (final ISwitchFragment.Case aCase : aSwitch.cases()) {
                text.append(caseOf(aCase.values()
                        .stream()
                        .map(value -> "." + value.name())
                        .collect(Collectors.joining(", ")), aCase.body(), 0));
            }
            aSwitch.defaultBlock().ifPresent(defaultBlock -> text.append(INDENT.repeat(depth)).append("default:")
                    .append(note(defaultBlock, ImmutableList.of())).append('\n').append(indented(defaultBlock, 0)));
            depth--;
            return text.append(INDENT.repeat(depth)).append('}').toString();
        }

        @Override
        public String visitFor(@Nonnull final IForFragment loop) {
            return "for " + loop.variable() + " in " + expression(loop.sequence()) + " " + block(loop.body(), 1);
        }

        @Override
        public String visitResolvedFor(@Nonnull final IResolvedForFragment loop) {
            return "for " + slot(0) + " in " + expression(loop.sequence()) + " " + block(loop.body(), 1);
        }

        @Override
        public String visitConsume(@Nonnull final IConsumeFragment consume) {
            final StringBuilder text = new StringBuilder(consume.isGuarded() ? "guarded consume " : "consume ")
                    .append(expression(consume.stream()));
            consume.state().ifPresent(state -> text.append(" with ").append(state.name()).append(": ")
                    .append(state.type()).append(" = ").append(expression(state.initialValue())));
            text.append(" {\n");
            depth++;
            text.append(caseOf(".value(" + consume.valueCase().binding().orElseThrow() + ")",
                    consume.valueCase().body(), 0));
            consume.endCase().ifPresent(endCase -> text.append(caseOf(".end", endCase.body(), 0)));
            text.append(caseOf(".stopped(" + consume.stoppedCase().binding().orElseThrow() + ")",
                    consume.stoppedCase().body(), 0));
            depth--;
            return text.append(INDENT.repeat(depth)).append('}').toString();
        }

        /**
         * Prints a resolved consume. The state takes slot 0 of each case, and the element of the value case and the
         * reason of the stopped case take the slot after it.
         */
        @Override
        public String visitResolvedConsume(@Nonnull final IResolvedConsumeFragment consume) {
            final StringBuilder text = new StringBuilder(consume.isGuarded() ? "guarded consume " : "consume ")
                    .append(expression(consume.stream()));
            consume.initialState().ifPresent(initialState -> text.append(" with ").append(slot(0)).append(": ")
                    .append(consume.stateType().orElseThrow()).append(" = ").append(expression(initialState)));
            text.append(" {\n");
            final int stateCount = consume.initialState().isPresent() ? 1 : 0;
            depth++;
            text.append(caseOf(".value(" + slot(stateCount) + ")", consume.valueCase(), stateCount + 1));
            consume.endCase().ifPresent(endCase -> text.append(caseOf(".end", endCase, stateCount)));
            text.append(caseOf(".stopped(" + slot(stateCount) + ")", consume.stoppedCase(), stateCount + 1));
            depth--;
            return text.append(INDENT.repeat(depth)).append('}').toString();
        }

        @Override
        public String visitReturn(@Nonnull final IReturnFragment aReturn) {
            return "return" + aReturn.value().map(value -> " " + expression(value)).orElse("");
        }

        @Override
        public String visitYield(@Nonnull final IYieldFragment aYield) {
            return "yield " + expression(aYield.value());
        }

        @Override
        public String visitYieldBreak(@Nonnull final IYieldBreakFragment yieldBreak) {
            return "yield break" + yieldBreak.reason().map(reason -> " " + expression(reason)).orElse("");
        }

        @Override
        public String visitContinue(@Nonnull final IContinueFragment aContinue) {
            return "continue " + expression(aContinue.value());
        }

        @Override
        public String visitDeclaration(@Nonnull final IStatementFragment declaration) {
            return "// " + declaration(declaration);
        }
    }

    private final class ExpressionPrinter implements IExpressionVisitor<String> {
        @Override
        public String visitLiteral(@Nonnull final ILiteralFragment literal) {
            return literal(literal);
        }

        @Override
        public String visitVariableReference(@Nonnull final IVariableReferenceFragment reference) {
            return reference.name();
        }

        @Override
        public String visitResolvedLocalReference(@Nonnull final IResolvedLocalReferenceFragment reference) {
            return "{" + reference.depth() + ":" + reference.slot() + "}";
        }

        @Override
        public String visitResolvedCaptureReference(@Nonnull final IResolvedCaptureReferenceFragment reference) {
            return "{c" + reference.index() + "}";
        }

        @Override
        public String visitFunctionReference(@Nonnull final IFunctionReferenceFragment reference) {
            final Optional<IFunctionIdentityFragment> identity = reference.identity();
            if (identity.isPresent() && !identity.get().isInstance()) {
                // a reference to a variant of an overloaded function names the variant by its type arguments
                final List<IType> typeArguments = reference.typeArguments().isEmpty()
                        ? identity.get().key()
                        : reference.typeArguments();
                return identity.get().module().map(module -> module.get(module.size() - 1) + ".").orElse("")
                        + identity.get().name() + typeArguments(typeArguments);
            }
            // a template instance is printed as its definition: the key of the instance of a variant is concrete
            final IFunctionFragment function = identity.isPresent()
                    ? Objects.requireNonNull(definitions.get(identity.get()))
                    : reference.function().orElseThrow();
            final List<IType> typeArguments = reference.typeArguments().isEmpty() && function.variant().isPresent()
                    ? function.variant().get().typeArguments()
                    : reference.typeArguments();
            return functionName(function) + typeArguments(typeArguments);
        }

        @Override
        public String visitFunctionCall(@Nonnull final IFunctionCallFragment call) {
            return expression(call.callee()) + "(" + expressions(call.arguments()) + ")";
        }

        @Override
        public String visitFieldAccess(@Nonnull final IFieldAccessFragment access) {
            return expression(access.record()) + "." + fieldName(access.field(), access.ordinal());
        }

        @Override
        public String visitNullableFieldAccess(@Nonnull final INullableFieldAccessFragment access) {
            return expression(access.record()) + "?." + fieldName(access.field(), access.ordinal());
        }

        @Override
        public String visitSubscript(@Nonnull final ISubscriptFragment subscript) {
            return expression(subscript.array()) + "[" + expression(subscript.index()) + "]";
        }

        @Override
        public String visitRecordConstructor(@Nonnull final IRecordConstructorFragment constructor) {
            final List<IRecordConstructorFragment.Field> fields = constructor.fields();
            final String values = fields.stream()
                    .map(field -> field.name().map(name -> name + ": ").orElse("") + expression(field.value()))
                    .collect(Collectors.joining(", ", "(", ")"));
            // only the long form writes a record without fields or with one field without a name
            final boolean isLongForm = fields.isEmpty() || fields.size() == 1 && fields.get(0).name().isEmpty();
            return isLongForm ? "#record" + values : values;
        }

        /**
         * Prints a concatenation of records as the record constructor that adds the fields of each part that is a
         * record with {@code repeat each}, which writes it without a pack.
         */
        @Override
        public String visitRecordConcatenation(@Nonnull final IRecordConcatenationFragment concatenation) {
            return concatenation.parts().stream()
                    .map(part -> part.addsFields()
                            ? "repeat each " + expression(part.value())
                            : part.name().map(name -> name + ": ").orElse("") + expression(part.value()))
                    .collect(Collectors.joining(", ", "#record(", ")"));
        }

        @Override
        public String visitArrayConstructor(@Nonnull final IArrayConstructorFragment constructor) {
            return "[" + expressions(constructor.elements()) + "]";
        }

        @Override
        public String visitMetaConstructor(@Nonnull final IMetaConstructorFragment constructor) {
            return "#meta<" + constructor.typeArgument() + ">()";
        }

        @Override
        public String visitTagConstructor(@Nonnull final ITagConstructorFragment constructor) {
            return constructor.tag()
                    .map(tag -> "#tag<" + constructor.type().union() + ">(." + tag.name() + ")")
                    .orElse("#tag<" + constructor.type().union() + ", " + constructor.type().member() + ">()");
        }

        @Override
        public String visitTagsConstructor(@Nonnull final ITagsConstructorFragment constructor) {
            return constructor.tags().isEmpty()
                    ? "#tags<" + constructor.type().union() + ", " + constructor.type().subUnion() + ">()"
                    : "#tags<" + constructor.type().union() + ">(" + constructor.tags()
                           .stream()
                           .map(tag -> "." + tag.name())
                           .collect(Collectors.joining(", ")) + ")";
        }

        @Override
        public String visitUnionConstructor(@Nonnull final IUnionConstructorFragment constructor) {
            return "#union(" + expression(constructor.token()) + ", " + expression(constructor.value()) + ")";
        }

        @Override
        public String visitNarrowing(@Nonnull final INarrowingFragment narrowing) {
            return expression(narrowing.value()) + " by " + expression(narrowing.token());
        }

        @Override
        public String visitNullable(@Nonnull final INullableFragment nullable) {
            return "#nullable(" + expression(nullable.expression()) + ")";
        }

        @Override
        public String visitClosure(@Nonnull final IClosureFragment closure) {
            final List<String> parameters = closure.parameters()
                    .stream()
                    .map(parameter -> parameter.name() + ": " + parameter.type())
                    .collect(ImmutableList.toImmutableList());
            return closure(parameters, closure.resultType(), closure.body(), ImmutableList.of());
        }

        @Override
        public String visitResolvedClosure(@Nonnull final IResolvedClosureFragment closure) {
            final List<IType> parameterTypes = closure.parameterTypes();
            final ImmutableList.Builder<String> parameters = ImmutableList.builder();
            for (int i = 0; i < parameterTypes.size(); i++) {
                parameters.add(slot(i) + ": " + parameterTypes.get(i));
            }
            return closure(parameters.build(), closure.resultType(), closure.body(), closure.captures());
        }

        @Override
        public String visitStreamBlock(@Nonnull final IStreamBlockFragment streamBlock) {
            return streamBlock(streamBlock.body(), ImmutableList.of());
        }

        @Override
        public String visitResolvedStreamBlock(@Nonnull final IResolvedStreamBlockFragment streamBlock) {
            return streamBlock(streamBlock.body(), streamBlock.captures());
        }
    }
}
