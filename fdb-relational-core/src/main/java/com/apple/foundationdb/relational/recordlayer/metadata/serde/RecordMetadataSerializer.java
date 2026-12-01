/*
 * RecordMetadataSerializer.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2025 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.recordlayer.metadata.serde;

import com.apple.foundationdb.annotation.API;

import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.RecordMetaDataBuilder;
import com.apple.foundationdb.record.metadata.Index;
import com.apple.foundationdb.record.metadata.IndexPredicate;
import com.apple.foundationdb.record.metadata.JoinedRecordTypeBuilder;
import com.apple.foundationdb.record.metadata.RecordTypeBuilder;
import com.apple.foundationdb.record.metadata.UnnestedRecordTypeBuilder;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.relational.api.metadata.InvokedRoutine;
import com.apple.foundationdb.relational.api.metadata.SchemaTemplate;
import com.apple.foundationdb.relational.api.metadata.StoredQuery;
import com.apple.foundationdb.relational.api.metadata.SyntheticTable;
import com.apple.foundationdb.relational.api.metadata.Table;
import com.apple.foundationdb.relational.api.metadata.View;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerIndex;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerInvokedRoutine;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerJoinedSyntheticTable;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerTable;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerUnnestedSyntheticTable;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerView;
import com.apple.foundationdb.relational.recordlayer.metadata.SkeletonVisitor;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import com.google.protobuf.Descriptors;

import javax.annotation.Nonnull;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@API(API.Status.EXPERIMENTAL)
public class RecordMetadataSerializer extends SkeletonVisitor {

    @Nonnull
    private final RecordMetaDataBuilder builder;

    private int recordTypeCounter;

    public RecordMetadataSerializer(@Nonnull final Descriptors.FileDescriptor fileDescriptor) {
        this(RecordMetaData.newBuilder().setRecords(fileDescriptor));
    }

    public RecordMetadataSerializer(@Nonnull final RecordMetaDataBuilder builder) {
        this.builder = builder;
        this.recordTypeCounter = 0;
    }

    @Override
    public void visit(@Nonnull Table table) {
        Assert.thatUnchecked(table instanceof RecordLayerTable);
        final var recLayerTable = (RecordLayerTable) table;
        final KeyExpression keyExpression = recLayerTable.getPrimaryKey();
        final RecordTypeBuilder recordType = getBuilder().getRecordType(recLayerTable.getType().getStorageName());
        recordType.setRecordTypeKey(recordTypeCounter++);
        recordType.setPrimaryKey(keyExpression);
    }

    private void visit(@Nonnull final RecordLayerUnnestedSyntheticTable unnestedSyntheticTable) {
        final UnnestedRecordTypeBuilder builder =
                getBuilder().addUnnestedRecordType(unnestedSyntheticTable.getType().getStorageName());
        final RecordTypeBuilder recordTypeBuilder = getBuilder().getRecordType(unnestedSyntheticTable.getParentTableStorageName());
        builder.addParentConstituent(unnestedSyntheticTable.getAlias(), recordTypeBuilder);
        final Map<String, Descriptors.Descriptor> descriptorsByAlias = new LinkedHashMap<>();
        descriptorsByAlias.put(unnestedSyntheticTable.getAlias(), recordTypeBuilder.getDescriptor());
        for (final RecordLayerUnnestedSyntheticTable.NestedConstituent nested : unnestedSyntheticTable.getConstituents()) {
            final Descriptors.Descriptor owningProto = descriptorsByAlias.get(nested.getParentAlias());
            Assert.notNullUnchecked(owningProto, "unknown parent constituent '" + nested.getParentAlias()
                    + "' for constituent '" + nested.getAlias() + "'");
            final List<String> fieldPath = nested.getFieldPath();
            Descriptors.Descriptor constituentDescriptor = owningProto;
            for (final String fieldName : fieldPath.subList(0, fieldPath.size() - 1)) {
                constituentDescriptor = messageFieldOf(constituentDescriptor, fieldName, nested.getAlias())
                        .getMessageType();
            }
            // the array itself is the last field on the path: of messages for a struct array, of scalars otherwise
            final Descriptors.FieldDescriptor arrayField = fieldOf(constituentDescriptor,
                    fieldPath.get(fieldPath.size() - 1), nested.getAlias());
            if (arrayField.getType() == Descriptors.FieldDescriptor.Type.MESSAGE) {
                builder.addNestedConstituent(nested.getAlias(), arrayField.getMessageType(),
                        nested.getParentAlias(), nested.getNestingExpression());
                descriptorsByAlias.put(nested.getAlias(), arrayField.getMessageType());
            } else {
                // a scalar element is held in a wrapper message, which no other constituent can be unnested from
                builder.addScalarNestedConstituent(nested.getAlias(), arrayField.toProto().getType(),
                        nested.getParentAlias(), nested.getNestingExpression());
            }
        }
    }

    @Nonnull
    private static Descriptors.FieldDescriptor fieldOf(@Nonnull final Descriptors.Descriptor descriptor,
                                                       @Nonnull final String fieldName,
                                                       @Nonnull final String constituentAlias) {
        final Descriptors.FieldDescriptor field = descriptor.findFieldByName(fieldName);
        Assert.notNullUnchecked(field, "field '" + fieldName + "' on the path to constituent '"
                + constituentAlias + "' not found on '" + descriptor.getName() + "'");
        return field;
    }

    @Nonnull
    private static Descriptors.FieldDescriptor messageFieldOf(@Nonnull final Descriptors.Descriptor descriptor,
                                                              @Nonnull final String fieldName,
                                                              @Nonnull final String constituentAlias) {
        final Descriptors.FieldDescriptor field = fieldOf(descriptor, fieldName, constituentAlias);
        Assert.thatUnchecked(field.getType() == Descriptors.FieldDescriptor.Type.MESSAGE,
                "field '" + fieldName + "' on the path to constituent '" + constituentAlias
                        + "' is not a nested type, so it cannot be navigated through");
        return field;
    }

    private void visit(@Nonnull final RecordLayerJoinedSyntheticTable joinedSyntheticTable) {
        final JoinedRecordTypeBuilder typeBuilder =
                getBuilder().addJoinedRecordType(joinedSyntheticTable.getType().getStorageName());
        for (final RecordLayerJoinedSyntheticTable.JoinedConstituent constituent : joinedSyntheticTable.getConstituents()) {
            typeBuilder.addConstituent(constituent.alias(),
                    getBuilder().getRecordType(constituent.tableStorageName()), false);
        }
        for (final RecordLayerJoinedSyntheticTable.JoinCondition joinCondition : joinedSyntheticTable.getJoinConditions()) {
            typeBuilder.addJoin(joinCondition.leftAlias(), joinCondition.leftExpression(),
                    joinCondition.rightAlias(), joinCondition.rightExpression());
        }
    }

    @Override
    public void visit(@Nonnull com.apple.foundationdb.relational.api.metadata.Index index) {
        // Note: this does not preserve the index added and lest modified version, necessary
        // correctly handling index rebuilds when the template is updated. This also results
        // in the RecordMetaData builder updating its version, so the resulting meta-data will not
        // have a version that matches the schema template's version
        // See: TODO (Relational index misses version information)
        Assert.thatUnchecked(index instanceof RecordLayerIndex);
        final RecordLayerIndex recLayerIndex = (RecordLayerIndex) index;
        getBuilder().addIndex(recLayerIndex.getTableStorageName(),
                new Index(index.getName(),
                        recLayerIndex.getKeyExpression(),
                        index.getIndexType(),
                        recLayerIndex.getOptions(),
                        recLayerIndex.getPredicate() == null ? null : IndexPredicate.fromProto(recLayerIndex.getPredicate())));
    }

    @Override
    public void visit(@Nonnull final InvokedRoutine invokedRoutine) {
        // do not serialize temporary routines in the record metadata.
        if (invokedRoutine.isTemporary()) {
            return;
        }
        final var recordLayerInvokedRoutine = Assert.castUnchecked(invokedRoutine, RecordLayerInvokedRoutine.class);
        getBuilder().addUserDefinedFunction(recordLayerInvokedRoutine.asSerializableFunction());
    }

    @Override
    public void visit(@Nonnull final View view) {
        final var recordLayerView = Assert.castUnchecked(view, RecordLayerView.class);
        getBuilder().addView(recordLayerView.asRawView());
    }

    @Override
    public void visit(@Nonnull final SyntheticTable syntheticTable) {
        if (syntheticTable instanceof RecordLayerUnnestedSyntheticTable unnestedSyntheticTable) {
            visit(unnestedSyntheticTable);
        } else if (syntheticTable instanceof RecordLayerJoinedSyntheticTable joinedSyntheticTable) {
            visit(joinedSyntheticTable);
        } else {
            Assert.failUnchecked("synthetic table kind not supported");
        }
    }

    @Override
    public void visit(@Nonnull SchemaTemplate schemaTemplate) {
        Assert.thatUnchecked(schemaTemplate instanceof RecordLayerSchemaTemplate);
        getBuilder().setSplitLongRecords(schemaTemplate.isEnableLongRows());
        getBuilder().setStoreRecordVersions(schemaTemplate.isStoreRowVersions());
        getBuilder().setVersion(schemaTemplate.getVersion());
    }

    @Override
    public void visit(@Nonnull final StoredQuery storedQuery) {
        final var preparedCases = storedQuery.getPreparedCases().stream()
                .map(preparedCase -> preparedCase.entrySet().stream()
                        .collect(ImmutableMap.toImmutableMap(Map.Entry::getKey, state -> state.getValue().name())))
                .collect(ImmutableList.<Map<String, String>>toImmutableList());
        getBuilder().addStoredQuery(storedQuery.getName(), storedQuery.getQuery(), storedQuery.getTempFunctions(),
                storedQuery.getParameters(), preparedCases);
    }

    @Nonnull
    public RecordMetaDataBuilder getBuilder() {
        return builder;
    }
}
