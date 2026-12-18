/*
 * TransformedRecordSerializer.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2018 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.record.provider.common;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.RecordCoreArgumentException;
import com.apple.foundationdb.record.RecordCoreException;
import com.apple.foundationdb.record.RecordMetaData;
import com.apple.foundationdb.record.logging.LogMessageKeys;
import com.apple.foundationdb.record.metadata.RecordType;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoredRecord;
import com.apple.foundationdb.record.provider.foundationdb.FDBStoredRecordBuilder;
import com.apple.foundationdb.tuple.Tuple;
import com.google.common.base.Verify;
import com.google.protobuf.Message;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/**
 * A {@link RecordSerializer} implementation that transforms the bytes produced
 * by another serializer before returning (and likewise performs the reverse
 * transformation before deserializing). At the moment, the transformations
 * are encryption and compression, but other transformations could be
 * added in the future.
 *
 * <p>This serializer will begin each serialized string with a prefix
 * (see {@link TransformedRecordSerializerPrefix} for details)
 * containing information about which transformations were performed. This
 * way, when deserializing, it can detect which transformations were applied
 * so it knows which ones it needs to use to restore the original record.
 * This also allows it to do things like decide not to compress records, even
 * if compression is turned on, if the compression algorithm actually produces
 * a byte array that is larger than the raw record, for example.
 *
 * <p>This base class does not itself support encryption: an exception will be thrown
 * when trying to construct a serializer with encryption enabled or when encountering
 * a serialized record that requires decryption. Subclasses, such as {@link TransformedRecordSerializerJCE},
 * implement encryption and have additional state like secret keys.
 *
 * <p>It is designed to be compatible with the {@link DynamicMessageRecordSerializer}
 * insofar as it can deserialize records written by that serializer, though
 * records serialized by this class cannot be read by instances of that class.
 * In the future, we might remove that capability (when all existing data
 * have been migrated to use this class).
 *
 * @param <M> type of {@link Message} that underlying records will use
 */
@API(API.Status.UNSTABLE)
public class TransformedRecordSerializer<M extends Message> implements RecordSerializer<M> {
    protected static final int DEFAULT_COMPRESSION_LEVEL = Deflater.BEST_COMPRESSION;
    protected static final int MIN_COMPRESSION_VERSION = 1;
    protected static final int MAX_COMPRESSION_VERSION = 1;

    @Nonnull
    protected final RecordSerializer<M> inner;
    protected final boolean compressWhenSerializing;
    protected final int compressionLevel;
    protected final boolean encryptWhenSerializing;
    protected final double writeValidationRatio;
    protected final double writeEncryptionValidationRatio;
    protected final boolean failOnDeserializeReattempt;
    protected final int deserializeReattemptCount;

    protected TransformedRecordSerializer(@Nonnull RecordSerializer<M> inner,
                                          boolean compressWhenSerializing,
                                          int compressionLevel,
                                          boolean encryptWhenSerializing,
                                          double writeValidationRatio,
                                          double writeEncryptionValidationRatio,
                                          boolean failOnDeserializeReattempt,
                                          int deserializeReattemptCount) {
        this.inner = inner;
        this.compressWhenSerializing = compressWhenSerializing;
        this.compressionLevel = compressionLevel;
        this.encryptWhenSerializing = encryptWhenSerializing;
        this.writeValidationRatio = writeValidationRatio;
        this.writeEncryptionValidationRatio = writeEncryptionValidationRatio;
        this.failOnDeserializeReattempt = failOnDeserializeReattempt;
        this.deserializeReattemptCount = deserializeReattemptCount;
    }

    protected void compress(@Nonnull TransformedRecordSerializerState state, @Nullable StoreTimer timer) {
        long startTime = System.nanoTime();

        increment(timer, Counts.RECORD_BYTES_BEFORE_COMPRESSION, state.getLength());

        // compressed data stores 5 bytes of header info. Hence, it is only fruitful to compress if the uncompressed data
        // has more than 5 bytes otherwise the compressed data will always be more than the original.
        if (state.getLength() > 5) {
            // Compressed bytes have 5 bytes of prefixed information about the compression state.
            byte[] compressed = new byte[state.getLength()];

            // Actually compress. If we end up filling the buffer, then just return the uncompressed value because it's
            // pointless to compress if we actually increase the amount of data.
            //
            // `Deflater` is `AutoCloseable` as of JDK 25, but the build targets Java 17. So we explicitly call
            // `end()` in `finally` and suppress `PMD.CloseResource` for the time being.
            @SuppressWarnings("PMD.CloseResource")
            Deflater compressor = new Deflater(compressionLevel);
            int compressedLength;
            try {
                compressor.setInput(state.getData(), state.getOffset(), state.getLength());
                compressor.finish(); // necessary to include checksum
                compressedLength = compressor.deflate(compressed, 5, compressed.length - 5, Deflater.FULL_FLUSH);
            } finally {
                compressor.end();
            }
            if (compressedLength == compressed.length - 5) {
                increment(timer, Counts.RECORD_BYTES_AFTER_COMPRESSION, state.getLength());
                state.setCompressed(false);
            } else {
                // Write compression version number and uncompressed size as these
                // meta-data are needed when decompressing.
                compressed[0] = (byte)MAX_COMPRESSION_VERSION;
                ByteBuffer.wrap(compressed, 1, 4).order(ByteOrder.BIG_ENDIAN).putInt(state.getLength());
                state.setCompressed(true);
                increment(timer, Counts.RECORD_BYTES_AFTER_COMPRESSION, compressedLength + 5);
                state.setDataArray(compressed, 0, compressedLength + 5);
            }
        } else {
            increment(timer, Counts.RECORD_BYTES_AFTER_COMPRESSION, state.getLength());
        }

        if (timer != null) {
            timer.recordSinceNanoTime(Events.COMPRESS_SERIALIZED_RECORD, startTime);
            if (!state.isCompressed()) {
                timer.increment(Counts.ESCHEW_RECORD_COMPRESSION);
            }
        }
    }

    private void increment(@Nullable StoreTimer timer, StoreTimer.Count counter, int amount) {
        if (timer != null) {
            timer.increment(counter, amount);
        }
    }

    protected void encrypt(@Nonnull TransformedRecordSerializerState state, @Nullable StoreTimer timer) throws GeneralSecurityException {
        throw new RecordSerializationException("this serializer cannot encrypt");
    }

    private boolean shouldIncludeInSample(double ratio) {
        return ratio >= 1.0 || (ratio > 0.0 && ThreadLocalRandom.current().nextDouble() < ratio);
    }

    private boolean shouldValidateSerialization() {
        return shouldIncludeInSample(writeValidationRatio);
    }

    private boolean shouldValidateEncryption() {
        return shouldIncludeInSample(writeEncryptionValidationRatio);
    }

    private void validateEncryption(@Nonnull byte[] beforeEncrypt, @Nonnull byte[] afterEncrypt, @Nonnull RecordType recordType, @Nonnull M rec, @Nullable StoreTimer timer) {
        final TransformedRecordSerializerState verifyState = new TransformedRecordSerializerState(afterEncrypt);
        try {
            decrypt(verifyState, timer);
        } catch (GeneralSecurityException ex) {
            final FDBStoredRecordBuilder<M> recordBuilder = FDBStoredRecord.<M>newBuilder()
                    .setRecordType(recordType)
                    .setRecord(rec);
            final Tuple primaryKey = recordType.getPrimaryKey().evaluateMessageSingleton(recordBuilder, rec).toTuple();
            throw new RecordSerializationValidationException("encryption validation error: decryption failed", recordType, primaryKey, ex);
        }
        if (!Arrays.equals(verifyState.getDataArray(), beforeEncrypt)) {
            FDBStoredRecordBuilder<M> recordBuilder = FDBStoredRecord.<M>newBuilder()
                    .setRecordType(recordType)
                    .setRecord(rec);
            final Tuple primaryKey = recordType.getPrimaryKey().evaluateMessageSingleton(recordBuilder, rec).toTuple();
            throw new RecordSerializationValidationException("encryption validation error: decrypted bytes do not match original", recordType, primaryKey);
        }
    }

    @Nonnull
    @Override
    public byte[] serialize(@Nonnull RecordMetaData metaData,
                            @Nonnull RecordType recordType,
                            @Nonnull M rec,
                            @Nullable StoreTimer timer) {
        byte[] innerSerialized = inner.serialize(metaData, recordType, rec, timer);

        TransformedRecordSerializerState state = new TransformedRecordSerializerState(innerSerialized);

        if (compressWhenSerializing) {
            compress(state, timer);
        }

        if (encryptWhenSerializing) {
            final byte[] beforeEncrypt = state.getDataArray();
            try {
                encrypt(state, timer);
            } catch (GeneralSecurityException ex) {
                throw new RecordSerializationException("encryption error", ex)
                        .addLogInfo("recordType", recordType.getName())
                        .addLogInfo(LogMessageKeys.META_DATA_VERSION, metaData.getVersion());
            }
            if (shouldValidateEncryption()) {
                validateEncryption(beforeEncrypt, state.getDataArray(), recordType, rec, timer);
            }
        }

        TransformedRecordSerializerPrefix.encodePrefix(state);

        if (shouldValidateSerialization()) {
            validateSerialization(metaData, recordType, rec, state.getDataArray(), timer);
        }

        return state.getDataArray();
    }

    protected void decompress(@Nonnull TransformedRecordSerializerState state, @Nullable StoreTimer timer) throws DataFormatException {
        final long startTime = System.nanoTime();

        // At the moment, there is only one compression version, so
        // we after we've verified it is in the right range, we
        // can just move on. If we ever introduce a new format version,
        // we will need to make this code more complicated.
        int compressionVersion = state.getData()[state.getOffset()];
        if (compressionVersion < MIN_COMPRESSION_VERSION || compressionVersion > MAX_COMPRESSION_VERSION) {
            throw new RecordSerializationException("unknown compression version")
                    .addLogInfo("compressionVersion", compressionVersion);
        }

        int decompressedLength = ByteBuffer.wrap(state.getData(), state.getOffset() + 1, 4).order(ByteOrder.BIG_ENDIAN).getInt();
        if (decompressedLength < 0) {
            throw new RecordSerializationException("invalid decompressed length")
                    .addLogInfo("decompressedLength", decompressedLength);
        }
        byte[] decompressed = new byte[decompressedLength];

        // `Inflater` is `AutoCloseable` as of JDK 25, but the build targets Java 17. So we explicitly call
        // `end()` in `finally` and suppress `PMD.CloseResource` for the time being.
        @SuppressWarnings("PMD.CloseResource")
        Inflater decompressor = new Inflater();
        try {
            decompressor.setInput(state.getData(), state.getOffset() + 5, state.getLength() - 5);
            int actualDecompressedSize = decompressor.inflate(decompressed);
            if (actualDecompressedSize < decompressedLength) {
                throw new RecordSerializationException("decompressed record too small")
                        .addLogInfo(LogMessageKeys.EXPECTED, decompressedLength)
                        .addLogInfo(LogMessageKeys.ACTUAL, actualDecompressedSize);
            } else if (decompressor.getRemaining() > 0) {
                throw new RecordSerializationException("decompressed record too large")
                        .addLogInfo(LogMessageKeys.EXPECTED, decompressedLength);
            }
        } finally {
            decompressor.end();
        }

        state.setDataArray(decompressed);

        if (timer != null) {
            timer.recordSinceNanoTime(Events.DECOMPRESS_SERIALIZED_RECORD, startTime);
        }
    }

    protected void decrypt(@Nonnull TransformedRecordSerializerState state, @Nullable StoreTimer timer) throws GeneralSecurityException {
        throw new RecordSerializationException("this serializer cannot decrypt");
    }

    @SuppressWarnings("PMD.PreserveStackTrace")
    private void decompressOrThrow(@Nonnull RecordMetaData metaData,
                                   @Nonnull Tuple primaryKey,
                                   @Nonnull TransformedRecordSerializerState state,
                                   @Nullable StoreTimer timer) {
        try {
            decompress(state, timer);
        } catch (RecordCoreException ex) {
            throw ex.addLogInfo(LogMessageKeys.META_DATA_VERSION, metaData.getVersion())
                    .addLogInfo(LogMessageKeys.PRIMARY_KEY, primaryKey);
        } catch (DataFormatException ex) {
            throw new RecordSerializationException("decompression error", ex)
                    .addLogInfo(LogMessageKeys.META_DATA_VERSION, metaData.getVersion())
                    .addLogInfo(LogMessageKeys.PRIMARY_KEY, primaryKey);
        }
    }

    @SuppressWarnings("PMD.PreserveStackTrace")
    private void decryptOrThrow(@Nonnull RecordMetaData metaData,
                                @Nonnull Tuple primaryKey,
                                @Nonnull TransformedRecordSerializerState state,
                                @Nullable StoreTimer timer) {
        try {
            decrypt(state, timer);
        } catch (RecordCoreException ex) {
            throw ex.addLogInfo(LogMessageKeys.META_DATA_VERSION, metaData.getVersion())
                    .addLogInfo(LogMessageKeys.PRIMARY_KEY, primaryKey);
        } catch (GeneralSecurityException ex) {
            throw new RecordSerializationException("decryption error", ex)
                    .addLogInfo(LogMessageKeys.META_DATA_VERSION, metaData.getVersion())
                    .addLogInfo(LogMessageKeys.PRIMARY_KEY, primaryKey);
        }
    }

    @Nonnull
    @Override
    public M deserialize(@Nonnull RecordMetaData metaData,
                         @Nonnull Tuple primaryKey,
                         @Nonnull byte[] serialized,
                         @Nullable StoreTimer timer) {
        TransformedRecordSerializerState state = new TransformedRecordSerializerState(serialized);
        if (!TransformedRecordSerializerPrefix.decodePrefix(state, primaryKey)) {
            return inner.deserialize(metaData, primaryKey, serialized, timer);
        }
        decryptAndDecompressWithRetries(metaData, primaryKey, serialized, state, timer);
        return inner.deserialize(metaData, primaryKey, state.getDataArray(), timer);
    }

    private void decryptAndDecompressWithRetries(@Nonnull RecordMetaData metaData,
                                                 @Nonnull Tuple primaryKey,
                                                 @Nonnull byte[] serialized,
                                                 @Nonnull TransformedRecordSerializerState state,
                                                 @Nullable StoreTimer timer) {
        TransformedRecordSerializerState attemptState = state;
        RecordCoreException lastAttemptFailure = null;
        int succeededAt = -1;
        for (int attempt = 0; attempt <= deserializeReattemptCount; attempt++) {
            if (attempt != 0) {
                attemptState = new TransformedRecordSerializerState(serialized);
                Verify.verify(TransformedRecordSerializerPrefix.decodePrefix(attemptState, primaryKey));
            }
            try {
                decryptAndDecompress(metaData, primaryKey, attemptState, timer);
                succeededAt = attempt;
                break;
            } catch (RecordCoreException failure) {
                lastAttemptFailure = failure;
            }
        }
        if (succeededAt < 0) {
            throw Verify.verifyNotNull(lastAttemptFailure)
                    .addLogInfo(LogMessageKeys.RETRY_COUNT, deserializeReattemptCount)
                    .addLogInfo(LogMessageKeys.RESULT, "failure");
        } else if (succeededAt > 0 && failOnDeserializeReattempt) {
            // deserialization succeeded on retry; however since failOnDeserializeReattempt is set, we throw an error
            throw new RecordSerializationException("deserialization error", lastAttemptFailure)
                    .addLogInfo(LogMessageKeys.META_DATA_VERSION, metaData.getVersion())
                    .addLogInfo(LogMessageKeys.PRIMARY_KEY, primaryKey)
                    .addLogInfo(LogMessageKeys.RETRY_COUNT, succeededAt)
                    .addLogInfo(LogMessageKeys.RESULT, "success");
        } else if (succeededAt != 0) {
            state.setDataArray(attemptState.getDataArray());
        }
    }

    private void decryptAndDecompress(@Nonnull RecordMetaData metaData,
                                      @Nonnull Tuple primaryKey,
                                      @Nonnull TransformedRecordSerializerState state,
                                      @Nullable StoreTimer timer) {
        if (state.isEncrypted()) {
            decryptOrThrow(metaData, primaryKey, state, timer);
        }
        if (state.isCompressed()) {
            decompressOrThrow(metaData, primaryKey, state, timer);
        }
    }

    @Nonnull
    @Override
    public RecordSerializer<Message> widen() {
        return new TransformedRecordSerializer<>(inner.widen(), compressWhenSerializing, compressionLevel,
                encryptWhenSerializing, writeValidationRatio, writeEncryptionValidationRatio, failOnDeserializeReattempt,
                deserializeReattemptCount);
    }

    @Nonnull
    public RecordSerializer<M> untransformed() {
        return inner;
    }

    /**
     * Creates a new {@link Builder TransformedRecordSerializer.Builder} instance
     * that is backed by the default serializer for {@link Message}s, namely
     * a {@link DynamicMessageRecordSerializer}. Methods on the returned
     * <code>Builder</code> instance can be used to specify which transformations
     * to apply after using the default serializer.
     *
     * @return <code>Builder</code> instance backed by a {@link DynamicMessageRecordSerializer}
     */
    public static Builder<Message> newDefaultBuilder() {
        return newBuilder(DynamicMessageRecordSerializer.instance());
    }

    /**
     * Creates a new {@link Builder TransformedRecordSerializer.Builder} instance around
     * the given serializer. Methods on the <code>Builder</code> instance can be used to
     * specify which transformations after using the provided serializer.
     *
     * @param inner {@link RecordSerializer} to use before/after applying transformations
     * @param <M> type of {@link Message} that underlying records will use
     * @return <code>Builder</code> instance that can be used to specify transformations
     */
    public static <M extends Message> Builder<M> newBuilder(@Nonnull RecordSerializer<M> inner) {
        return new Builder<>(inner);
    }

    /**
     * Builder class for the {@link TransformedRecordSerializer} class. The methods
     * on this builder allows the user to specify parameters that can then be
     * used to specify which transformations should be applied before serializing
     * the record. It can also be used to specify parameters that will then be
     * applied to serialized data before deserializing, though the prefix of
     * records themselves are what specify the needed transformations.
     *
     * @param <M> type of {@link Message} that underlying records will use
     */
    public static class Builder<M extends Message> {
        @Nonnull
        protected final RecordSerializer<M> inner;
        protected boolean compressWhenSerializing;
        protected int compressionLevel = DEFAULT_COMPRESSION_LEVEL;
        protected boolean encryptWhenSerializing;
        protected double writeValidationRatio;
        protected double writeEncryptionValidationRatio;
        protected boolean failOnDeserializeReattempt;
        protected int deserializeReattemptCount;

        protected Builder(@Nonnull RecordSerializer<M> inner) {
            this.inner = inner;
        }

        /**
         * Whether to compress records after serializing. Should
         * compression and encryption both be set, then the data
         * will be compressed before they are encrypted. By default,
         * records are not compressed. The compression level
         * can be specified with {@link #setCompressionLevel(int)}.
         *
         * @param compressWhenSerializing <code>true</code> if records should be compressed and <code>false</code> otherwise
         * @return this <code>Builder</code>
         */
        @Nonnull
        public Builder<M> setCompressWhenSerializing(boolean compressWhenSerializing) {
            this.compressWhenSerializing = compressWhenSerializing;
            return this;
        }

        /**
         * Compression level to use if compressing. These should be the
         * same levels as used by the {@link Deflater} class (which
         * are the same levels as used by zlib). The higher the level,
         * the better the compression will be but the slower or more
         * CPU intensive it will be. The default level if none is
         * set here is {@value DEFAULT_COMPRESSION_LEVEL}. Setting
         * this does <i>not</i> automatically enable compression when
         * serializing.
         *
         * @param level the compression level (0-9)
         * @return this <code>Builder</code>
         * @see Deflater
         */
        @Nonnull
        public Builder<M> setCompressionLevel(int level) {
            this.compressionLevel = level;
            return this;
        }

        /**
         * Whether to encrypt records after serializing. Should
         * compression and encryption both be set, then data
         * will be compressed before they are encrypted. By
         * default, records are not encrypted. The base {@link TransformedRecordSerializer} class
         * does not support encryption, so {@link #build} will throw on exception.
         * But subclasses such as {@link TransformedRecordSerializerJCE} do support it.
         * When using those builders and enabling encryption, the user must also call appropriate methods
         * to specify the encryption key.
         *
         * @param encryptWhenSerializing <code>true</code> if records should be encrypted and <code>false</code> otherwise
         * @return this <code>Builder</code>
         */
        @Nonnull
        public Builder<M> setEncryptWhenSerializing(boolean encryptWhenSerializing) {
            this.encryptWhenSerializing = encryptWhenSerializing;
            return this;
        }

        /**
         * Allows the user to specify a portion of serializations that will be validated.
         * Every validated serialization will call {@link RecordSerializer#validateSerialization(RecordMetaData, RecordType, Message, byte[], StoreTimer)}
         * to ensure that data that has been serialized can be deserialized back to the original
         * record. If the ratio is less than or equal to 0.0, no record serializations will be
         * validated. If the ratio is greater than or equal to 1.0, all serializations will be
         * validated. Otherwise, a random sampling of records will be selected.
         *
         * @param writeValidationRatio what ratio of record serializations should be validated
         * @return this <code>Builder</code>
         */
        @Nonnull
        public Builder<M> setWriteValidationRatio(double writeValidationRatio) {
            this.writeValidationRatio = writeValidationRatio;
            return this;
        }

        /**
         * Allows the user to specify a portion of encryptions that will be validated. Every validated encryption will
         * decrypt the result and verify it matches the original plaintext. If the decrypted result does not match the
         * original plaintext, a {@link RecordSerializationValidationException} is thrown, causing the write to fail.
         * If the ratio is less than or equal to 0.0, no encryptions will be validated. If the ratio is greater than
         * or equal to 1.0, all encryptions will be validated. Otherwise, a random sampling will be selected.
         *
         * @param writeEncryptionValidationRatio what ratio of record encryptions should be validated
         * @return this <code>Builder</code>
         */
        @Nonnull
        public Builder<M> setWriteEncryptionValidationRatio(double writeEncryptionValidationRatio) {
            this.writeEncryptionValidationRatio = writeEncryptionValidationRatio;
            return this;
        }

        /**
         * Whether to throw an exception when a deserialization retry is attempted.
         * By default, the result of the first successful deserialization is returned to the user
         * without any indication that there were any failed deserialization attempts.
         *
         * @param failOnDeserializeReattempt <code>true</code> if deserialization retries should throw
         * @return this <code>Builder</code>
         */
        @Nonnull
        public Builder<M> setFailOnDeserializeReattempt(boolean failOnDeserializeReattempt) {
            this.failOnDeserializeReattempt = failOnDeserializeReattempt;
            return this;
        }

        /**
         * The number of times to reattempt deserialization when decryption or decompression fails.
         * Defaults to {@code 0} (no retries). Setting this to a positive value enables retries.
         *
         * @param deserializeReattemptCount the maximum number of retry attempts
         * @return this <code>Builder</code>
         */
        @Nonnull
        public Builder<M> setDeserializeReattemptCount(int deserializeReattemptCount) {
            this.deserializeReattemptCount = deserializeReattemptCount;
            return this;
        }

        /**
         * Construct a {@link TransformedRecordSerializer} from the
         * parameters specified by this builder. If one has enabled
         * encryption at serialization time, then this will fail
         * with an {@link RecordCoreArgumentException}.
         *
         * @return a {@link TransformedRecordSerializer} from this <code>Builder</code>
         * @throws RecordCoreArgumentException if encryption is enabled when serializing but no encryption is specified
         */
        public TransformedRecordSerializer<M> build() {
            if (encryptWhenSerializing) {
                throw new RecordCoreArgumentException("cannot encrypt when serializing using this class");
            }
            return new TransformedRecordSerializer<>(
                    inner,
                    compressWhenSerializing,
                    compressionLevel,
                    encryptWhenSerializing,
                    writeValidationRatio,
                    writeEncryptionValidationRatio,
                    failOnDeserializeReattempt,
                    deserializeReattemptCount);
        }
    }
}
