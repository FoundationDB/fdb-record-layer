/*
 * FrlIrOptions.java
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

import com.apple.foundationdb.annotation.API;
import com.google.common.base.Preconditions;

import javax.annotation.Nonnull;
import java.util.Objects;

/**
 * The options of the compiler of FRL-IR. Each option is a limit that ends a check or a lowering that would not end, or
 * that would take a long time, with an error that names the limit. A program that stays within the limits gets the
 * same result with each value of them.
 *
 * <ul>
 *     <li>{@link #maxVariantSearchNodes()}: the checker searches the combinations of the variants of the calls of a
 *     statement, and the values of the nullabilities that no requirement decides. It splits each statement into
 *     components and searches each component alone. The number of combinations can grow exponentially with the size
 *     of a component.</li>
 *     <li>{@link #maxInstantiationDepth()}: the checker makes a template instance for each list of type arguments of a
 *     reference to a template. A template instance whose type arguments grow at each level, such as a template instance
 *     for {@code T} that refers to the template instance for {@code [T]}, makes new template instances without
 *     end.</li>
 *     <li>{@link #maxInliningDepth()}: lowering inlines the calls of the functions that FRL-IR defines. A chain of
 *     calls, each one inlined into the body of the one before it, makes the inlined code grow with the length of the
 *     chain. A cycle of calls is a recursion, which lowering rejects before it inlines, see
 *     {@link com.apple.foundationdb.record.ir.lowering.Lowering}.</li>
 * </ul>
 *
 * <p>The phases read the limits through {@link FrlIrLibrary}, see {@code FrlIrCompiler}. The checker reads the limits
 * of the variant search and of the nesting of template instances, and lowering reads the limit of the inlining depth.
 * {@link #DEFAULT} has the default value of each limit. Later, the relational layer can make the options from its
 * connection options.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class FrlIrOptions {
    /**
     * The default limit of the inlining depth, see {@link #maxInliningDepth()}.
     */
    public static final int DEFAULT_MAX_INLINING_DEPTH = 64;

    /**
     * The default limit of the nesting of template instances, see {@link #maxInstantiationDepth()}.
     */
    public static final int DEFAULT_MAX_INSTANTIATION_DEPTH = 64;

    /**
     * The default limit of the variant search, see {@link #maxVariantSearchNodes()}. The library, the example
     * scripts, and the tests need at most 4 calls of one search for one statement.
     */
    public static final int DEFAULT_MAX_VARIANT_SEARCH_NODES = 1024;

    /**
     * The options with the default value of each limit.
     */
    @Nonnull
    public static final FrlIrOptions DEFAULT = newBuilder().build();

    private final int maxInliningDepth;
    private final int maxInstantiationDepth;
    private final int maxVariantSearchNodes;

    private FrlIrOptions(@Nonnull final Builder builder) {
        this.maxInliningDepth = builder.maxInliningDepth;
        this.maxInstantiationDepth = builder.maxInstantiationDepth;
        this.maxVariantSearchNodes = builder.maxVariantSearchNodes;
    }

    /**
     * Returns the limit of the inlining depth. The inlining depth of a call is the number of inlined calls whose
     * inlined bodies contain the call. Lowering counts it where a reference to a function becomes a closure: as the
     * number of the functions of the deepest chain of references below the reference. Inlining leaves a few calls as
     * calls, so this count is an upper bound of the inlining depth.
     *
     * @return the largest inlining depth, at least 1
     */
    public int maxInliningDepth() {
        return maxInliningDepth;
    }

    /**
     * Returns the limit of the nesting of template instances: the number of template instances of which each one needs
     * the next one for its check. The checker checks the template instances that a statement needs after the statement,
     * one level after the other, and a chain of template instances deeper than the limit fails.
     *
     * @return the largest nesting of template instances, at least 1
     */
    public int maxInstantiationDepth() {
        return maxInstantiationDepth;
    }

    /**
     * Returns the limit of one search of the checker: of the search for the variants of the calls of one component of a
     * statement, and of the search for the values of the nullabilities of one component. Each search is a recursive
     * method, and the limit counts its calls. One call computes the lower bound of the cost of the variants or the
     * values on trial, and then it tries the variants of the next choice, or the two values of the next nullability,
     * each with a call of its own. If a search needs more calls, the check of the statement fails. Type arguments and
     * stated types can then make the choices without a search.
     *
     * @return the largest number of calls of one search, at least 1
     */
    public int maxVariantSearchNodes() {
        return maxVariantSearchNodes;
    }

    /**
     * Returns a builder with the values of these options.
     *
     * @return a new builder
     */
    @Nonnull
    public Builder toBuilder() {
        return new Builder()
                .setMaxInliningDepth(maxInliningDepth)
                .setMaxInstantiationDepth(maxInstantiationDepth)
                .setMaxVariantSearchNodes(maxVariantSearchNodes);
    }

    /**
     * Returns a builder with the default value of each limit.
     *
     * @return a new builder
     */
    @Nonnull
    public static Builder newBuilder() {
        return new Builder();
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof FrlIrOptions that && maxInliningDepth == that.maxInliningDepth
                && maxInstantiationDepth == that.maxInstantiationDepth
                && maxVariantSearchNodes == that.maxVariantSearchNodes;
    }

    @Override
    public int hashCode() {
        return Objects.hash(maxInliningDepth, maxInstantiationDepth, maxVariantSearchNodes);
    }

    @Nonnull
    @Override
    public String toString() {
        return "FrlIrOptions[maxInliningDepth=" + maxInliningDepth + ", maxInstantiationDepth=" + maxInstantiationDepth
                + ", maxVariantSearchNodes=" + maxVariantSearchNodes + "]";
    }

    /**
     * A builder of options. Each limit starts with its default value.
     */
    public static final class Builder {
        private int maxInliningDepth = DEFAULT_MAX_INLINING_DEPTH;
        private int maxInstantiationDepth = DEFAULT_MAX_INSTANTIATION_DEPTH;
        private int maxVariantSearchNodes = DEFAULT_MAX_VARIANT_SEARCH_NODES;

        private Builder() {
        }

        /**
         * Sets the limit of the inlining depth, see {@link FrlIrOptions#maxInliningDepth()}.
         *
         * @param maxInliningDepth the largest inlining depth, at least 1
         * @return this builder
         * @throws IllegalArgumentException if the limit is less than 1
         */
        @Nonnull
        public Builder setMaxInliningDepth(final int maxInliningDepth) {
            Preconditions.checkArgument(maxInliningDepth >= 1, "the limit of the inlining depth must be at least 1");
            this.maxInliningDepth = maxInliningDepth;
            return this;
        }

        /**
         * Sets the limit of the nesting of template instances, see {@link FrlIrOptions#maxInstantiationDepth()}.
         *
         * @param maxInstantiationDepth the largest nesting of template instances, at least 1
         * @return this builder
         * @throws IllegalArgumentException if the limit is less than 1
         */
        @Nonnull
        public Builder setMaxInstantiationDepth(final int maxInstantiationDepth) {
            Preconditions.checkArgument(maxInstantiationDepth >= 1,
                    "the limit of the nesting of template instances must be at least 1");
            this.maxInstantiationDepth = maxInstantiationDepth;
            return this;
        }

        /**
         * Sets the limit of one search of the checker, see {@link FrlIrOptions#maxVariantSearchNodes()}.
         *
         * @param maxVariantSearchNodes the largest number of calls of one search, at least 1
         * @return this builder
         * @throws IllegalArgumentException if the limit is less than 1
         */
        @Nonnull
        public Builder setMaxVariantSearchNodes(final int maxVariantSearchNodes) {
            Preconditions.checkArgument(maxVariantSearchNodes >= 1,
                    "the limit of the variant search must be at least 1");
            this.maxVariantSearchNodes = maxVariantSearchNodes;
            return this;
        }

        /**
         * Returns the options with the values of this builder.
         *
         * @return the options
         */
        @Nonnull
        public FrlIrOptions build() {
            return new FrlIrOptions(this);
        }
    }
}
