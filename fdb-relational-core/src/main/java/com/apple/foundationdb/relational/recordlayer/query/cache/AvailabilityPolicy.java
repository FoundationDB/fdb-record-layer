/*
 * AvailabilityPolicy.java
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

package com.apple.foundationdb.relational.recordlayer.query.cache;

import com.apple.foundationdb.annotation.API;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Decides the availability level of an {@link AvailabilityAwareMultiStageCache}: which availability key a lookup
 * uses, and which cached values may serve a lookup under a key other than the one they were stored under.
 *
 * <p>An availability key describes the environment a value was produced in, for example the indexes that were readable
 * when a plan was made. Each secondary entry has a <em>scope</em>, the part of the environment that can affect its
 * values (for a query, every index it could use). A lookup's availability key is its environment restricted to that
 * scope. A value stored under one key may serve a lookup under another when {@link #canServe} says so; the cache
 * then makes it available under the other key without producing it again.
 *
 * <p>{@link #unrestricted()} has a single availability key and reproduces a three-level cache.
 *
 * @param <A> the type of the availability key, also used for the scope
 * @param <V> the type of the cached values
 */
@API(API.Status.EXPERIMENTAL)
public interface AvailabilityPolicy<A, V> {

    /**
     * Returns the scope of every secondary entry if it is known before any value is stored, or {@code null} if it has
     * to be learned from the first value with {@link #scopeOf}.
     *
     * @return the fixed scope, or {@code null}
     */
    @Nullable
    A fixedScope();

    /**
     * Returns the scope of a secondary entry, learned from the first value stored under it.
     *
     * @param value the first value stored under the secondary entry
     * @return the scope of the secondary entry
     */
    @Nonnull
    A scopeOf(@Nonnull V value);

    /**
     * Returns the availability key of a lookup.
     *
     * @param requested the environment of the lookup, or {@code null} for an unrestricted environment
     * @param scope the scope of the secondary entry
     * @return the availability key: {@code requested} restricted to {@code scope}
     */
    @Nonnull
    A keyOf(@Nullable A requested, @Nonnull A scope);

    /**
     * Returns whether a value stored under one availability key may serve a lookup under another.
     *
     * @param requested the availability key of the lookup
     * @param storedUnder the availability key the value was stored under when it was produced
     * @param value the value
     * @return {@code true} if {@code value} may serve the lookup
     */
    boolean canServe(@Nonnull A requested, @Nonnull A storedUnder, @Nonnull V value);

    /**
     * Returns the policy with a single availability key, {@link Unrestricted#ANY}. Every lookup uses that key, so the
     * availability level holds one entry per secondary entry and the cache behaves as a three-level cache.
     *
     * @param <V> the type of the cached values
     * @return the unrestricted policy
     */
    @Nonnull
    @SuppressWarnings("unchecked")
    static <V> AvailabilityPolicy<Unrestricted, V> unrestricted() {
        return (AvailabilityPolicy<Unrestricted, V>)UnrestrictedPolicy.INSTANCE;
    }

    /**
     * The only availability key of {@link #unrestricted()}.
     */
    enum Unrestricted {
        ANY
    }

    /**
     * The policy returned by {@link #unrestricted()}.
     */
    final class UnrestrictedPolicy implements AvailabilityPolicy<Unrestricted, Object> {
        @Nonnull
        private static final UnrestrictedPolicy INSTANCE = new UnrestrictedPolicy();

        private UnrestrictedPolicy() {
        }

        @Nonnull
        @Override
        public Unrestricted fixedScope() {
            return Unrestricted.ANY;
        }

        @Nonnull
        @Override
        public Unrestricted scopeOf(@Nonnull final Object value) {
            return Unrestricted.ANY;
        }

        @Nonnull
        @Override
        public Unrestricted keyOf(@Nullable final Unrestricted requested, @Nonnull final Unrestricted scope) {
            return Unrestricted.ANY;
        }

        @Override
        public boolean canServe(@Nonnull final Unrestricted requested, @Nonnull final Unrestricted storedUnder,
                                @Nonnull final Object value) {
            return true;
        }
    }
}
