/*
 * DatabaseHandle.java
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

package com.apple.foundationdb.relational.yamltests;

import javax.annotation.Nonnull;
import java.net.URI;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A database (and schema) that was allocated by the framework for the test, e.g. by a {@code schema_template:} block.
 *
 * <p>Because the framework owns the database, it knows where it is: {@link #getClusterIndex()} is the index of the
 * cluster that currently hosts it. Connections that target this database resolve the cluster at the time they are
 * opened (see {@link ConnectionTarget}), so the database can be relocated between blocks without the test noticing.
 * Databases that are hard-coded in a {@code .yamsql} file do not have a handle, and are never relocated.</p>
 */
public final class DatabaseHandle {
    @Nonnull
    private final String databasePath;
    @Nonnull
    private final String schemaName;
    @Nonnull
    private final AtomicInteger clusterIndex;

    public DatabaseHandle(@Nonnull String databasePath, @Nonnull String schemaName) {
        this(databasePath, schemaName, 0);
    }

    public DatabaseHandle(@Nonnull String databasePath, @Nonnull String schemaName, int clusterIndex) {
        this.databasePath = databasePath;
        this.schemaName = schemaName;
        this.clusterIndex = new AtomicInteger(clusterIndex);
    }

    /**
     * The path of the database, for example {@code /FRL/YAML_0123456789ABCDEF_DB}.
     *
     * @return the database path
     */
    @Nonnull
    public String getDatabasePath() {
        return databasePath;
    }

    @Nonnull
    public String getSchemaName() {
        return schemaName;
    }

    /**
     * The connection URI of the schema within this database.
     *
     * @return a {@code jdbc:embed:} URI
     */
    @Nonnull
    public URI getUri() {
        return URI.create("jdbc:embed:" + databasePath + "?schema=" + schemaName);
    }

    /**
     * The index of the cluster that currently hosts the database.
     *
     * @return the cluster index
     */
    public int getClusterIndex() {
        return clusterIndex.get();
    }

    /**
     * Record that the database now lives in a different cluster. This only updates where subsequent connections
     * go; it does not move any data.
     *
     * @param newClusterIndex the index of the cluster that now hosts the database
     */
    public void setClusterIndex(int newClusterIndex) {
        clusterIndex.set(newClusterIndex);
    }

    @Override
    public String toString() {
        return getUri() + " [cluster=" + getClusterIndex() + "]";
    }
}
