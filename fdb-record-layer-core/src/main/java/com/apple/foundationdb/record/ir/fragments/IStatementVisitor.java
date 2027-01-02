/*
 * IStatementVisitor.java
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

import com.apple.foundationdb.annotation.API;

import javax.annotation.Nonnull;

/**
 * A visitor of statements, with one method for each kind of statement, see {@link IStatementFragment#accept}. A phase
 * that handles statements, such as rewriting or execution, implements this interface instead of testing the class of
 * each statement. So a new kind of statement is a compile error in every phase until the phase handles it.
 *
 * <p>Two methods stand for more than one class. An expression is also a statement, see {@link #visitExpression}, and
 * an expression has its own visitor, see {@link IExpressionVisitor}. A declaration does not run, and the phases treat
 * all declarations alike, see {@link #visitDeclaration}.</p>
 *
 * @param <R> the type of the result of a visit
 */
@API(API.Status.EXPERIMENTAL)
public interface IStatementVisitor<R> {
    /**
     * Visits an expression that is a statement, such as a call of a function whose result the program does not use.
     *
     * @param expression the expression
     * @return the result of the visit
     */
    R visitExpression(@Nonnull IExpressionFragment expression);

    /**
     * Visits a let as checking gives it, with the name of its variable. Resolution replaces each one with a
     * resolved let.
     *
     * @param let the let
     * @return the result of the visit
     */
    R visitLet(@Nonnull ILetFragment let);

    R visitResolvedLet(@Nonnull IResolvedLetFragment let);

    /**
     * Visits a var as checking gives it, with the name of its variable. Resolution replaces each one with a resolved
     * var.
     *
     * @param var the var
     * @return the result of the visit
     */
    R visitVar(@Nonnull IVarFragment var);

    R visitResolvedVar(@Nonnull IResolvedVarFragment var);

    /**
     * Visits an assignment as checking gives it, with the name of its variable. Resolution replaces each one with a
     * resolved assignment, which has the address of the variable.
     *
     * @param assignment the assignment
     * @return the result of the visit
     */
    R visitAssignment(@Nonnull IAssignmentFragment assignment);

    R visitResolvedAssignment(@Nonnull IResolvedAssignmentFragment assignment);

    R visitIf(@Nonnull IIfFragment anIf);

    /**
     * Visits an optional binding as checking gives it, with the name of its variable. Resolution replaces each one
     * with a resolved optional binding.
     *
     * @param ifLet the optional binding
     * @return the result of the visit
     */
    R visitIfLet(@Nonnull IIfLetFragment ifLet);

    R visitResolvedIfLet(@Nonnull IResolvedIfLetFragment ifLet);

    R visitSwitch(@Nonnull ISwitchFragment aSwitch);

    /**
     * Visits a for loop as checking gives it, with the name of its loop variable. Resolution replaces each one with a
     * resolved for loop.
     *
     * @param loop the for loop
     * @return the result of the visit
     */
    R visitFor(@Nonnull IForFragment loop);

    R visitResolvedFor(@Nonnull IResolvedForFragment loop);

    R visitWhile(@Nonnull IWhileFragment loop);

    R visitBlockStatement(@Nonnull IBlockStatementFragment blockStatement);

    /**
     * Visits a consume as checking gives it, with the names that it binds. Resolution replaces each one with a resolved
     * consume.
     *
     * @param consume the consume
     * @return the result of the visit
     */
    R visitConsume(@Nonnull IConsumeFragment consume);

    R visitResolvedConsume(@Nonnull IResolvedConsumeFragment consume);

    R visitReturn(@Nonnull IReturnFragment aReturn);

    R visitYield(@Nonnull IYieldFragment aYield);

    R visitYieldBreak(@Nonnull IYieldBreakFragment yieldBreak);

    R visitContinue(@Nonnull IContinueFragment aContinue);

    R visitContinueLoop(@Nonnull IContinueLoopFragment aContinue);

    R visitBreak(@Nonnull IBreakFragment aBreak);

    /**
     * Visits a declaration: of a function, an overloaded function, a type, a type alias, a module, an import, or the
     * package. A declaration only declares, so it does not run. Resolution drops the declarations, so a resolved
     * program has none.
     *
     * @param declaration the declaration
     * @return the result of the visit
     */
    R visitDeclaration(@Nonnull IStatementFragment declaration);
}
