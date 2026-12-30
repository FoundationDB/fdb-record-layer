/*
 * AliasMapAutoQATest.java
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

package com.apple.foundationdb.record.query.plan.cascades;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier.of;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional tests for {@link AliasMap}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class AliasMapAutoQATest {
    @Test
    void getSourceOrThrowMappedTargetReturnsSource() {
        // BUG AQA-85: AliasMap.getSourceOrThrow(target) calls getTarget(target) instead of getSource(target). Spec:
        // AliasMap.getSourceOrThrow javadoc ("Get the source for a target passed in or throw an exception in case there
        // is no mapping for the target alias").
        // getSourceOrThrow(target) must return the source bound to target, like getSource(target)
        final AliasMap aliasMap = AliasMap.ofAliases(of("a"), of("b"));

        assertThat(aliasMap.getSource(of("b"))).isEqualTo(of("a"));
        assertThat(aliasMap.getSourceOrThrow(of("b"))).isEqualTo(of("a"));
    }

    @Test
    void isCompatibleAgreesWithCombineMaybe() {
        // isCompatible(other) must be true exactly when combineMaybe(other) succeeds
        final AliasMap base = AliasMap.builder()
                .put(of("a"), of("x"))
                .put(of("b"), of("y"))
                .build();
        final List<AliasMap> others = ImmutableList.of(
                AliasMap.ofAliases(of("a"), of("x")),
                AliasMap.ofAliases(of("a"), of("z")),
                AliasMap.ofAliases(of("c"), of("x")),
                AliasMap.ofAliases(of("x"), of("a")),
                AliasMap.ofAliases(of("c"), of("z")),
                AliasMap.emptyMap());
        for (final AliasMap other : others) {
            assertThat(base.combineMaybe(other).isPresent())
                    .as("combineMaybe vs isCompatible for %s", other)
                    .isEqualTo(base.isCompatible(other));
        }
        assertThat(base.combine(AliasMap.ofAliases(of("x"), of("a"))))
                .isEqualTo(AliasMap.builder()
                        .put(of("a"), of("x"))
                        .put(of("b"), of("y"))
                        .put(of("x"), of("a"))
                        .build());
    }

    @Test
    void inverseAndFilterMappingsPreserveIdentityFlag() {
        // inverse swaps sources and targets; filterMappings that keeps only identities yields an identity map
        final AliasMap aliasMap = AliasMap.builder()
                .put(of("a"), of("a"))
                .put(of("b"), of("c"))
                .build();
        assertThat(aliasMap.definesOnlyIdentities()).isFalse();

        final AliasMap inverse = aliasMap.inverse();
        assertThat(inverse.getTarget(of("c"))).isEqualTo(of("b"));
        assertThat(inverse.getSource(of("b"))).isEqualTo(of("c"));
        assertThat(inverse.inverse()).isEqualTo(aliasMap);

        final AliasMap identities = aliasMap.filterMappings(CorrelationIdentifier::equals);
        assertThat(identities).isEqualTo(AliasMap.identitiesFor(Set.of(of("a"))));
        assertThat(identities.definesOnlyIdentities()).isTrue();
        assertThat(aliasMap.filterMappings((s, t) -> false).isEmpty()).isTrue();
    }
}
