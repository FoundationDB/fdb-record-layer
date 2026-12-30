/*
 * RelationalKeyspaceProviderAutoQATest.java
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

package com.apple.foundationdb.relational.recordlayer;

import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.net.URI;

/**
 * Additional tests of {@link RelationalKeyspaceProvider}.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class RelationalKeyspaceProviderAutoQATest {
    @Nonnull
    private static final String defaultDomain = "DEFAULT_DOMAIN";
    @Nonnull
    private final RelationalKeyspaceProvider keyspaceProvider = RelationalKeyspaceProvider.newInstanceForTesting();

    @Test
    void domainPathDatabaseReturnsDatabasePath() throws RelationalException {
        // BUG AQA-91: RelationalDomainPath.database(dbName) asserts INTERNING_LAYER.equals(dbName) (missing "!"), so it
        // rejects every ordinary name. Spec: RelationalKeyspaceProvider class javadoc ("domain_name |- dbName
        // (string)") and the "Invalid database name" message.
        // RelationalDomainPath.database(name) of an ordinary name returns the same path as parsing the URI
        keyspaceProvider.registerDomainIfNotExists(defaultDomain);
        final var domainPath = (RelationalKeyspaceProvider.RelationalDomainPath) keyspaceProvider.getKeySpace().path(defaultDomain);
        final var expected = keyspaceProvider.toDatabasePath(URI.create("/" + defaultDomain + "/theDatabase"));
        Assertions.assertThat(domainPath.database("theDatabase")).isEqualTo(expected);
    }

    @Test
    void domainOnlyUriIsNotADatabasePath() {
        // a URI naming only a domain is rejected by toDatabasePath with INVALID_PATH
        keyspaceProvider.registerDomainIfNotExists(defaultDomain);
        Assertions.assertThatThrownBy(() -> keyspaceProvider.toDatabasePath(URI.create("/" + defaultDomain)))
                .isInstanceOf(RelationalException.class)
                .extracting(e -> ((RelationalException) e).getErrorCode())
                .isEqualTo(ErrorCode.INVALID_PATH);
    }
}
