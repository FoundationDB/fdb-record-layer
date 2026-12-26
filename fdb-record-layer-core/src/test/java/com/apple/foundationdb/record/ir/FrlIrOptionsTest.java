/*
 * FrlIrOptionsTest.java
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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the options of the compiler of FRL-IR, {@link FrlIrOptions}.
 */
class FrlIrOptionsTest {
    @Test
    void defaultOptionsHaveDefaultLimits() {
        assertThat(FrlIrOptions.DEFAULT.maxInliningDepth()).isEqualTo(64);
        assertThat(FrlIrOptions.DEFAULT.maxInstantiationDepth()).isEqualTo(64);
        assertThat(FrlIrOptions.DEFAULT.maxVariantSearchNodes()).isEqualTo(1024);
        assertThat(FrlIrOptions.newBuilder().build()).isEqualTo(FrlIrOptions.DEFAULT);
    }

    @Test
    void builderSetsEachLimit() {
        final FrlIrOptions options = FrlIrOptions.newBuilder()
                .setMaxInliningDepth(5)
                .setMaxInstantiationDepth(6)
                .setMaxVariantSearchNodes(7)
                .build();
        assertThat(options.maxInliningDepth()).isEqualTo(5);
        assertThat(options.maxInstantiationDepth()).isEqualTo(6);
        assertThat(options.maxVariantSearchNodes()).isEqualTo(7);
        assertThat(options).isNotEqualTo(FrlIrOptions.DEFAULT);
        assertThat(options.toString())
                .isEqualTo("FrlIrOptions[maxInliningDepth=5, maxInstantiationDepth=6, maxVariantSearchNodes=7]");
    }

    @Test
    void toBuilderGivesEqualOptions() {
        final FrlIrOptions options = FrlIrOptions.newBuilder().setMaxVariantSearchNodes(10).build();
        final FrlIrOptions copy = options.toBuilder().build();
        assertThat(copy).isEqualTo(options);
        assertThat(copy.hashCode()).isEqualTo(options.hashCode());
        assertThat(options.toBuilder().setMaxInliningDepth(3).build().maxVariantSearchNodes()).isEqualTo(10);
    }

    @Test
    void builderRejectsLimitsBelowOne() {
        assertThatThrownBy(() -> FrlIrOptions.newBuilder().setMaxInliningDepth(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the limit of the inlining depth must be at least 1");
        assertThatThrownBy(() -> FrlIrOptions.newBuilder().setMaxInstantiationDepth(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the limit of the nesting of template instances must be at least 1");
        assertThatThrownBy(() -> FrlIrOptions.newBuilder().setMaxVariantSearchNodes(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("the limit of the variant search must be at least 1");
    }
}
