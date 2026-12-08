/*
 * LuceneQueryComponentTest.java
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

package com.apple.foundationdb.record.lucene;

import com.apple.foundationdb.record.PlanHashable;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests of {@link LuceneQueryComponent} that do not need a database.
 */
class LuceneQueryComponentTest {

    @Nonnull
    private static LuceneQueryComponent component(final boolean includeScoreValue) {
        return new LuceneQueryComponent(LuceneQueryType.QUERY, "vision", false, List.of("text"), false, null, null, includeScoreValue);
    }

    @Test
    void constructorsWithoutIncludeScoreValueDoNotIncludeScore() {
        assertThat(new LuceneQueryComponent("vision", List.of("text")).isIncludeScoreValue()).isFalse();
        assertThat(new LuceneQueryComponent("vision", List.of("text"), false).isIncludeScoreValue()).isFalse();
        assertThat(new LuceneQueryComponent(LuceneQueryType.QUERY, "vision", false, List.of("text"), false).isIncludeScoreValue()).isFalse();
        assertThat(new LuceneQueryComponent(LuceneQueryType.QUERY, "vision", false, List.of("text"), false, null, null).isIncludeScoreValue()).isFalse();
    }

    @Test
    void constructorWithIncludeScoreValueKeepsFlag() {
        assertThat(component(true).isIncludeScoreValue()).isTrue();
        assertThat(component(false).isIncludeScoreValue()).isFalse();
    }

    @Test
    void equalsAndHashCodeDependOnIncludeScoreValue() {
        final LuceneQueryComponent withoutScore = component(false);
        final LuceneQueryComponent withScore = component(true);

        assertThat(withoutScore).isEqualTo(new LuceneQueryComponent("vision", List.of("text"), false));
        assertThat(withoutScore).hasSameHashCodeAs(new LuceneQueryComponent("vision", List.of("text"), false));
        assertThat(withScore).isEqualTo(component(true)).hasSameHashCodeAs(component(true));
        assertThat(withScore).isNotEqualTo(withoutScore);
        assertThat(withScore.hashCode()).isNotEqualTo(withoutScore.hashCode());
    }

    @Test
    void planHashDependsOnIncludeScoreValueOnlyWhenSet() {
        final LuceneQueryComponent withoutScore = component(false);
        final LuceneQueryComponent withScore = component(true);

        // the hash of components that do not include the score is the same as before the flag existed
        assertThat(withoutScore.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isEqualTo(PlanHashable.objectsPlanHash(PlanHashable.CURRENT_FOR_CONTINUATION, LuceneQueryType.QUERY, "vision"));
        assertThat(withScore.planHash(PlanHashable.CURRENT_FOR_CONTINUATION))
                .isNotEqualTo(withoutScore.planHash(PlanHashable.CURRENT_FOR_CONTINUATION));
    }

    @Test
    void withNewFieldsKeepsIncludeScoreValue() {
        assertThat(component(true).withNewFields(List.of("text"), Set.of("text")).isIncludeScoreValue()).isTrue();
        assertThat(component(false).withNewFields(List.of("text"), Set.of("text")).isIncludeScoreValue()).isFalse();
    }
}
