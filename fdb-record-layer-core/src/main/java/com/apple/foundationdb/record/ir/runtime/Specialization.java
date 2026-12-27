/*
 * Specialization.java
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

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.fragments.IFunctionDeclarationFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.google.common.base.Preconditions;

import javax.annotation.Nonnull;
import java.util.Objects;

/**
 * The input of call-site initialization: a reference to an extern function, with the type arguments and the
 * specialized function type for which the program uses the function, and the type repository of the program. The
 * types are concrete, since lowering replaces the functions that FRL-IR defines, and with them their type parameters.
 * The type repository holds a descriptor for every record type and every enum type of the program, so that an
 * initializer can prepare what its call site needs, such as the builder of a message.
 */
@API(API.Status.EXPERIMENTAL)
public final class Specialization {
    @Nonnull
    private final IFunctionReferenceFragment reference;
    @Nonnull
    private final TypeRepository typeRepository;

    /**
     * Creates a specialization.
     *
     * @param reference the reference to the extern function, which must refer to a declaration
     * @param typeRepository the type repository of the program
     */
    public Specialization(@Nonnull final IFunctionReferenceFragment reference,
                          @Nonnull final TypeRepository typeRepository) {
        this.reference = Objects.requireNonNull(reference);
        this.typeRepository = Objects.requireNonNull(typeRepository);
        Preconditions.checkArgument(reference.function().orElse(null) instanceof IFunctionDeclarationFragment,
                "a specialization is of an extern function");
    }

    /**
     * {@return the reference to the extern function, with its type arguments and its specialized type}
     */
    @Nonnull
    public IFunctionReferenceFragment reference() {
        return reference;
    }

    /**
     * Returns the declaration of the extern function. For a variant of an overloaded function, this is the declaration
     * of the variant, whose key tells the variants apart, see {@link IFunctionDeclarationFragment#variant()}.
     *
     * @return the declaration that the reference refers to
     */
    @Nonnull
    public IFunctionDeclarationFragment declaration() {
        return (IFunctionDeclarationFragment)reference.function().orElseThrow();
    }

    /**
     * {@return the type repository of the program}
     */
    @Nonnull
    public TypeRepository typeRepository() {
        return typeRepository;
    }
}
