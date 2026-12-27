/*
 * IStatementFragment.java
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
 * A statement in a block or a program: a function, defined or declared, an overloaded function with its variants, a
 * type declaration, a type alias, the package statement of a program, a module with or without its members, an
 * import, a let, a var, an assignment, a yield or a yield break, a return, a continue, a break, a statement of control
 * flow, or an expression. An expression on its own is evaluated for its effect, and as the only statement of a block
 * it is the value of the block. Resolution replaces each let with a resolved let, which has no name, see
 * {@link IResolvedLetFragment}.
 */
@API(API.Status.EXPERIMENTAL)
public sealed interface IStatementFragment extends IFragment
        permits IFunctionFragment, IOverloadedFunctionBlockFragment, ITypeDeclarationFragment, ITypeAliasFragment,
                IPackageStatementFragment, IModuleFragment, IModuleBlockFragment, IImportFragment,
                ILetFragment, IResolvedLetFragment, IVarFragment, IResolvedVarFragment, IAssignmentFragment,
                IResolvedAssignmentFragment, IYieldFragment, IYieldBreakFragment, IReturnFragment, IContinueFragment,
                IBreakFragment, IContinueLoopFragment, IControlFlowFragment, IExpressionFragment {
    /**
     * Calls the method of the visitor for the kind of this statement.
     *
     * @param visitor the visitor
     * @param <R> the type of the result of the visit
     * @return the result of the visit
     */
    <R> R accept(@Nonnull IStatementVisitor<R> visitor);
}
