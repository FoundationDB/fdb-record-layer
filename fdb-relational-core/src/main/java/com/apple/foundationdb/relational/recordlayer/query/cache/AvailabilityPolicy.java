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
 * uses, and which cached values may be served under a key other than the one they were produced under.
 *
 * <p>An availability key describes the environment a value was produced in, for example the indexes that were readable
 * when a plan was made. Each secondary entry has a <em>scope</em>, the part of the environment that can affect its
 * values (for a query, every index it could use). A lookup's availability key is its environment restricted to that
 * scope. A value produced under one key may be served under another when {@link #canServe} says so; the cache
 * then makes it available under the other key without producing it again.
 *
 * <p>{@link #singleKey(Object)} has a single availability key and reproduces a three-level cache;
 * {@link #unrestricted()} is the one {@link MultiStageCache} uses.
 *
 * @param <A> the type of the availability key, also used for the scope
 * @param <V> the type of the cached values
 */
@API(API.Status.EXPERIMENTAL)
public interface AvailabilityPolicy<A, V> {

    /**
     * Returns the scope of a query: the part of a lookup's environment that can affect the query's values, which
     * {@link #keyOf} restricts the environment to. For index availability it is the indexes the query could use; a
     * {@link #singleKey single-key policy} returns its key.
     *
     * <p>The cache calls it once per query, with the query's first value, and keeps the result in the query's secondary
     * entry. It must therefore give the same scope for every value of the same secondary key, whichever comes first.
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
     * Returns whether a value produced under one availability key may be served under another.
     *
     * @param servedUnder the availability key the value would be served under
     * @param producedUnder the availability key the value was produced under
     * @param value the value
     * @return {@code true} if {@code value} may serve the lookup
     */
    boolean canServe(@Nonnull A servedUnder, @Nonnull A producedUnder, @Nonnull V value);

    /**
     * Returns a policy that turns the availability level off. Every lookup uses the same availability key,
     * {@code key}, and every value may be served under it, so each secondary entry holds exactly one availability entry,
     * with all of its values, and the cache behaves as a three-level cache.
     *
     * <p>Use it where nothing needs to be told apart below the secondary key: in {@link MultiStageCache}, which has no
     * notion of availability ({@link #unrestricted()}), and in the plan cache's default mode, whose query key already
     * holds the record store's readable indexes.
     *
     * @param key the only availability key. It is also the scope of every secondary entry, which a single-key policy
     *        never reads
     * @param <A> the type of the availability key
     * @param <V> the type of the cached values
     * @return the single-key policy
     */
    @Nonnull
    static <A, V> AvailabilityPolicy<A, V> singleKey(@Nonnull final A key) {
        return new SingleKeyPolicy<>(key);
    }

    /**
     * Returns the single-key policy whose key is {@link Unrestricted#ANY}, for a cache with no availability level of
     * its own; see {@link MultiStageCache}.
     *
     * @param <V> the type of the cached values
     * @return the unrestricted policy
     */
    @Nonnull
    static <V> AvailabilityPolicy<Unrestricted, V> unrestricted() {
        return singleKey(Unrestricted.ANY);
    }

    /**
     * The only availability key of {@link #unrestricted()}.
     */
    enum Unrestricted {
        ANY
    }

    /**
     * The policy returned by {@link #singleKey(Object)}.
     *
     * @param <A> the type of the availability key
     * @param <V> the type of the cached values
     */
    final class SingleKeyPolicy<A, V> implements AvailabilityPolicy<A, V> {
        @Nonnull
        private final A key;

        private SingleKeyPolicy(@Nonnull final A key) {
            this.key = key;
        }

        @Nonnull
        @Override
        public A scopeOf(@Nonnull final V value) {
            return key;
        }

        @Nonnull
        @Override
        public A keyOf(@Nullable final A requested, @Nonnull final A scope) {
            return key;
        }

        @Override
        public boolean canServe(@Nonnull final A servedUnder, @Nonnull final A producedUnder, @Nonnull final V value) {
            return true;
        }
    }
}
