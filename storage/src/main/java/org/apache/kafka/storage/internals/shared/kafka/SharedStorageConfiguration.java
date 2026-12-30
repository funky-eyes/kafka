/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.storage.internals.shared.kafka;

import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.storage.internals.log.LogConfig;
import org.apache.kafka.storage.internals.log.StorageExtensionContext;
import org.apache.kafka.storage.internals.log.StorageExtensionLoader;

import java.io.File;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** Parsed, Kafka-independent configuration for the shared WAL storage extension. */
public final class SharedStorageConfiguration {
    public static final String WAL_DIR_CONFIG = "shared.storage.wal.dir";
    public static final String WAL_ENGINE_CONFIG = "shared.storage.wal.engine";
    public static final String WAL_IO_BACKEND_CONFIG = "shared.storage.wal.io.backend";
    public static final String WAL_CAPACITY_BYTES_CONFIG = "shared.storage.wal.capacity.bytes";
    public static final String WAL_SEGMENT_BYTES_CONFIG = "shared.storage.wal.segment.bytes";
    public static final String WAL_ADMISSION_MAX_GROUPS_CONFIG = "shared.storage.wal.admission.max.groups";
    public static final String WAL_ADMISSION_MAX_BYTES_CONFIG = "shared.storage.wal.admission.max.bytes";
    public static final String WAL_ASYNC_PARTITION_APPEND_CONFIG = "shared.storage.wal.async.partition.append";
    public static final String WAL_EARLY_ACK_CONFIG = "shared.storage.wal.experimental.early.acks.one";
    public static final String WAL_BLOCK_LINGER_MS_CONFIG = "shared.storage.wal.block.linger.ms";
    public static final String OBJECT_TARGET_BYTES_CONFIG = "shared.storage.object.target.bytes";
    public static final String READ_INDEX_CACHE_ENTRIES_CONFIG = "shared.storage.read.index.cache.entries";
    public static final String READ_DATA_BLOCK_CACHE_BYTES_CONFIG = "shared.storage.read.data.block.cache.bytes";
    public static final String UPLOAD_INTERVAL_MS_CONFIG = "shared.storage.upload.interval.ms";
    public static final String UPLOAD_MAX_LINGER_MS_CONFIG = "shared.storage.upload.max.linger.ms";
    public static final String UPLOAD_WAL_PRESSURE_PERCENT_CONFIG = "shared.storage.upload.wal.pressure.percent";
    public static final String UPLOAD_MAX_INFLIGHT_CONFIG = "shared.storage.upload.max.inflight";
    public static final String ORPHAN_CLEANUP_INTERVAL_MS_CONFIG = "shared.storage.orphan.cleanup.interval.ms";
    public static final String ORPHAN_GRACE_MS_CONFIG = "shared.storage.orphan.grace.ms";
    public static final String LEGACY_SELECTORS_ENABLED_CONFIG = "shared.storage.legacy.selectors.enabled";
    public static final String TOPICS_CONFIG = "shared.storage.topics";
    public static final String TOPIC_PATTERN_CONFIG = "shared.storage.topic.pattern";

    public static final WalEngine DEFAULT_WAL_ENGINE = WalEngine.RING;
    public static final WalIoMode DEFAULT_WAL_IO_MODE = WalIoMode.NIO;
    public static final long DEFAULT_WAL_CAPACITY_BYTES = 2L * 1024 * 1024 * 1024;
    public static final long DEFAULT_WAL_SEGMENT_BYTES = 64L * 1024 * 1024;
    public static final int DEFAULT_WAL_ADMISSION_MAX_GROUPS = 4096;
    public static final long DEFAULT_WAL_ADMISSION_MAX_BYTES = 256L * 1024 * 1024;
    // Only parallel-block supports a physical reservation before durability.
    public static final boolean DEFAULT_WAL_ASYNC_PARTITION_APPEND = true;
    public static final boolean DEFAULT_WAL_EARLY_ACK = true;
    public static final long DEFAULT_WAL_BLOCK_LINGER_MS = 1L;
    public static final long DEFAULT_OBJECT_TARGET_BYTES = 32L * 1024 * 1024;
    public static final int DEFAULT_READ_INDEX_CACHE_ENTRIES = 1_024;
    public static final long DEFAULT_READ_DATA_BLOCK_CACHE_BYTES = 64L * 1024 * 1024;
    public static final long DEFAULT_UPLOAD_INTERVAL_MS = 100L;
    public static final long DEFAULT_UPLOAD_MAX_LINGER_MS = 1_000L;
    public static final int DEFAULT_UPLOAD_WAL_PRESSURE_PERCENT = 70;
    public static final int DEFAULT_UPLOAD_MAX_INFLIGHT = 4;
    public static final long DEFAULT_ORPHAN_CLEANUP_INTERVAL_MS = 60_000L;
    public static final long DEFAULT_ORPHAN_GRACE_MS = 10L * 60 * 1_000;

    private final Path walDir;
    private final WalEngine walEngine;
    private final WalIoMode walIoMode;
    private final long walCapacityBytes;
    private final long walSegmentBytes;
    private final int walAdmissionMaxGroups;
    private final long walAdmissionMaxBytes;
    private final boolean walAsyncPartitionAppend;
    private final boolean walEarlyAck;
    private final long walBlockLingerMs;
    private final long objectTargetBytes;
    private final int readIndexCacheEntries;
    private final long readDataBlockCacheBytes;
    private final long uploadIntervalMs;
    private final long uploadMaxLingerMs;
    private final int uploadWalPressurePercent;
    private final int uploadMaxInflight;
    private final long orphanCleanupIntervalMs;
    private final long orphanGraceMs;
    private final boolean legacySelectorsEnabled;
    private final Set<String> topics;
    private final Pattern topicPattern;

    private SharedStorageConfiguration(
        Path walDir,
        WalEngine walEngine,
        WalIoMode walIoMode,
        long walCapacityBytes,
        long walSegmentBytes,
        int walAdmissionMaxGroups,
        long walAdmissionMaxBytes,
        WalPipelineConfiguration walPipeline,
        long objectTargetBytes,
        ReadCacheConfiguration readCache,
        UploadConfiguration upload,
        OrphanConfiguration orphan,
        TopicSelection topicSelection
    ) {
        this.walDir = walDir;
        this.walEngine = walEngine;
        this.walIoMode = walIoMode;
        this.walCapacityBytes = walCapacityBytes;
        this.walSegmentBytes = walSegmentBytes;
        this.walAdmissionMaxGroups = walAdmissionMaxGroups;
        this.walAdmissionMaxBytes = walAdmissionMaxBytes;
        this.walAsyncPartitionAppend = walPipeline.asyncPartitionAppend();
        this.walEarlyAck = walPipeline.earlyAck();
        this.walBlockLingerMs = walPipeline.blockLingerMs();
        this.objectTargetBytes = objectTargetBytes;
        this.readIndexCacheEntries = readCache.indexEntries();
        this.readDataBlockCacheBytes = readCache.dataBlockBytes();
        this.uploadIntervalMs = upload.intervalMs();
        this.uploadMaxLingerMs = upload.maxLingerMs();
        this.uploadWalPressurePercent = upload.walPressurePercent();
        this.uploadMaxInflight = upload.maxInflight();
        this.orphanCleanupIntervalMs = orphan.cleanupIntervalMs();
        this.orphanGraceMs = orphan.graceMs();
        this.legacySelectorsEnabled = topicSelection.legacyEnabled();
        this.topics = topicSelection.topics();
        this.topicPattern = topicSelection.pattern();
    }

    public static SharedStorageConfiguration from(StorageExtensionContext context) {
        Objects.requireNonNull(context, "context");
        Object configuredWalDir = context.originals().get(WAL_DIR_CONFIG);
        Path walDir = configuredWalDir == null || configuredWalDir.toString().isBlank()
            ? defaultWalDir(context.liveLogDirs().get(0), context.brokerId())
            : Path.of(configuredWalDir.toString().trim()).toAbsolutePath().normalize();
        validateWalDirOutsideKafkaLogRoots(walDir, context);

        WalEngine walEngine = WalEngine.parse(context.originals().get(WAL_ENGINE_CONFIG));
        WalIoMode walIoMode = WalIoMode.parse(context.originals().get(WAL_IO_BACKEND_CONFIG));
        long walCapacityBytes = positiveLong(
            context.originals().get(WAL_CAPACITY_BYTES_CONFIG),
            DEFAULT_WAL_CAPACITY_BYTES,
            WAL_CAPACITY_BYTES_CONFIG
        );
        long walSegmentBytes = positiveLong(
            context.originals().get(WAL_SEGMENT_BYTES_CONFIG),
            DEFAULT_WAL_SEGMENT_BYTES,
            WAL_SEGMENT_BYTES_CONFIG
        );
        int walAdmissionMaxGroups = positiveInt(
            context.originals().get(WAL_ADMISSION_MAX_GROUPS_CONFIG),
            DEFAULT_WAL_ADMISSION_MAX_GROUPS,
            WAL_ADMISSION_MAX_GROUPS_CONFIG
        );
        long walAdmissionMaxBytes = positiveLong(
            context.originals().get(WAL_ADMISSION_MAX_BYTES_CONFIG),
            DEFAULT_WAL_ADMISSION_MAX_BYTES,
            WAL_ADMISSION_MAX_BYTES_CONFIG
        );
        boolean walAsyncPartitionAppend = asyncPartitionAppendEnabled(context.originals(), walEngine);
        boolean walEarlyAck = earlyAckEnabled(context.originals(), walAsyncPartitionAppend);
        long walBlockLingerMs = nonNegativeLong(context.originals().get(WAL_BLOCK_LINGER_MS_CONFIG),
            DEFAULT_WAL_BLOCK_LINGER_MS, WAL_BLOCK_LINGER_MS_CONFIG);
        if (walBlockLingerMs > 1_000L) {
            throw new IllegalArgumentException(WAL_BLOCK_LINGER_MS_CONFIG + " must not exceed 1000");
        }
        if (walEngine == WalEngine.ROTATING_FILE && walSegmentBytes > walCapacityBytes) {
            throw new IllegalArgumentException(
                WAL_SEGMENT_BYTES_CONFIG + " must not exceed " + WAL_CAPACITY_BYTES_CONFIG +
                    " when " + WAL_ENGINE_CONFIG + "=rotating-file");
        }
        long objectTargetBytes = positiveLong(
            context.originals().get(OBJECT_TARGET_BYTES_CONFIG),
            DEFAULT_OBJECT_TARGET_BYTES,
            OBJECT_TARGET_BYTES_CONFIG
        );
        ReadCacheConfiguration readCache = new ReadCacheConfiguration(
            nonNegativeInt(
                context.originals().get(READ_INDEX_CACHE_ENTRIES_CONFIG),
                DEFAULT_READ_INDEX_CACHE_ENTRIES,
                READ_INDEX_CACHE_ENTRIES_CONFIG
            ),
            nonNegativeLong(
                context.originals().get(READ_DATA_BLOCK_CACHE_BYTES_CONFIG),
                DEFAULT_READ_DATA_BLOCK_CACHE_BYTES,
                READ_DATA_BLOCK_CACHE_BYTES_CONFIG
            )
        );
        UploadConfiguration upload = new UploadConfiguration(
            positiveLong(
                context.originals().get(UPLOAD_INTERVAL_MS_CONFIG),
                DEFAULT_UPLOAD_INTERVAL_MS,
                UPLOAD_INTERVAL_MS_CONFIG
            ),
            nonNegativeLong(
                context.originals().get(UPLOAD_MAX_LINGER_MS_CONFIG),
                DEFAULT_UPLOAD_MAX_LINGER_MS,
                UPLOAD_MAX_LINGER_MS_CONFIG
            ),
            percentage(
                context.originals().get(UPLOAD_WAL_PRESSURE_PERCENT_CONFIG),
                DEFAULT_UPLOAD_WAL_PRESSURE_PERCENT,
                UPLOAD_WAL_PRESSURE_PERCENT_CONFIG
            ),
            positiveInt(
                context.originals().get(UPLOAD_MAX_INFLIGHT_CONFIG),
                DEFAULT_UPLOAD_MAX_INFLIGHT,
                UPLOAD_MAX_INFLIGHT_CONFIG
            )
        );
        OrphanConfiguration orphan = new OrphanConfiguration(
            positiveLong(
                context.originals().get(ORPHAN_CLEANUP_INTERVAL_MS_CONFIG),
                DEFAULT_ORPHAN_CLEANUP_INTERVAL_MS,
                ORPHAN_CLEANUP_INTERVAL_MS_CONFIG
            ),
            positiveLong(
                context.originals().get(ORPHAN_GRACE_MS_CONFIG),
                DEFAULT_ORPHAN_GRACE_MS,
                ORPHAN_GRACE_MS_CONFIG
            )
        );

        boolean legacySelectorsEnabled = booleanValue(
            context.originals().get(LEGACY_SELECTORS_ENABLED_CONFIG), LEGACY_SELECTORS_ENABLED_CONFIG);
        Set<String> topics = parseTopics(context.originals().get(TOPICS_CONFIG));
        Pattern topicPattern = parsePattern(context.originals().get(TOPIC_PATTERN_CONFIG));
        if (!legacySelectorsEnabled && (!topics.isEmpty() || topicPattern != null)) {
            throw new IllegalArgumentException("Broker topic selectors require " + LEGACY_SELECTORS_ENABLED_CONFIG +
                "=true during migration; use Topic " + TopicConfig.SHARED_STORAGE_ENABLE_CONFIG + " for new deployments");
        }
        return new SharedStorageConfiguration(
            walDir,
            walEngine,
            walIoMode,
            walCapacityBytes,
            walSegmentBytes,
            walAdmissionMaxGroups,
            walAdmissionMaxBytes,
            new WalPipelineConfiguration(walAsyncPartitionAppend, walEarlyAck, walBlockLingerMs),
            objectTargetBytes,
            readCache,
            upload,
            orphan,
            new TopicSelection(legacySelectorsEnabled, topics, topicPattern)
        );
    }

    private static Path defaultWalDir(File firstKafkaLogDir, int brokerId) {
        Path kafkaLogDir = firstKafkaLogDir.toPath().toAbsolutePath().normalize();
        Path fileName = kafkaLogDir.getFileName();
        if (fileName == null) {
            throw new IllegalArgumentException(
                "Kafka log directory cannot be the filesystem root when deriving " + WAL_DIR_CONFIG);
        }
        return kafkaLogDir
            .resolveSibling(fileName + ".shared-storage")
            .resolve("broker-" + brokerId)
            .resolve("wal")
            .normalize();
    }

    private static void validateWalDirOutsideKafkaLogRoots(Path walDir, StorageExtensionContext context) {
        for (File logDir : context.liveLogDirs()) {
            Path kafkaLogRoot = logDir.toPath().toAbsolutePath().normalize();
            if (walDir.startsWith(kafkaLogRoot)) {
                throw new IllegalArgumentException(
                    WAL_DIR_CONFIG + " must be outside every Kafka log directory because LogManager scans their " +
                        "children as topic-partition directories: walDir=" + walDir + ", kafkaLogDir=" + kafkaLogRoot);
            }
        }
    }

    public Path walDir() {
        return walDir;
    }

    public WalEngine walEngine() {
        return walEngine;
    }

    public WalIoMode walIoMode() {
        return walIoMode;
    }

    public long walCapacityBytes() {
        return walCapacityBytes;
    }

    public long walSegmentBytes() {
        return walSegmentBytes;
    }

    public int walAdmissionMaxGroups() {
        return walAdmissionMaxGroups;
    }

    public long walAdmissionMaxBytes() {
        return walAdmissionMaxBytes;
    }

    public boolean walAsyncPartitionAppend() {
        return walAsyncPartitionAppend;
    }

    public boolean walEarlyAck() {
        return walEarlyAck;
    }

    public long walBlockLingerMs() {
        return walBlockLingerMs;
    }

    public long objectTargetBytes() {
        return objectTargetBytes;
    }

    public int readIndexCacheEntries() {
        return readIndexCacheEntries;
    }

    public long readDataBlockCacheBytes() {
        return readDataBlockCacheBytes;
    }

    public long uploadIntervalMs() {
        return uploadIntervalMs;
    }

    public long uploadMaxLingerMs() {
        return uploadMaxLingerMs;
    }

    public int uploadWalPressurePercent() {
        return uploadWalPressurePercent;
    }

    public int uploadMaxInflight() {
        return uploadMaxInflight;
    }

    public long orphanCleanupIntervalMs() {
        return orphanCleanupIntervalMs;
    }

    public long orphanGraceMs() {
        return orphanGraceMs;
    }

    public boolean legacySelectorsEnabled() {
        return legacySelectorsEnabled;
    }

    /** Topic configuration is authoritative; absent configuration defaults to classic outside explicit migration. */
    public boolean useSharedStorage(String topic, LogConfig config) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(config, "config");
        if (topic.startsWith("__")) {
            if (config.sharedStorageEnable()) {
                throw new IllegalArgumentException("Kafka internal topics cannot use shared storage: " + topic);
            }
            return false;
        }
        if (config.originals().containsKey(TopicConfig.SHARED_STORAGE_ENABLE_CONFIG)) {
            return config.sharedStorageEnable();
        }
        return useSharedStorage(topic);
    }

    /** Legacy selector only. Never determines runtime upload ownership, which is bound to loaded Topic IDs. */
    public boolean useSharedStorage(String topic) {
        Objects.requireNonNull(topic, "topic");
        if (!legacySelectorsEnabled || topic.startsWith("__")) {
            return false;
        }
        if (topics.isEmpty() && topicPattern == null) {
            return true;
        }
        return topics.contains(topic) || (topicPattern != null && topicPattern.matcher(topic).matches());
    }

    private static boolean booleanValue(Object value, String name) {
        if (value == null) {
            return false;
        }
        String text = value.toString().trim();
        if (text.equalsIgnoreCase("true")) {
            return true;
        }
        if (text.equalsIgnoreCase("false")) {
            return false;
        }
        throw new IllegalArgumentException(name + " must be true or false");
    }

    private static long positiveLong(Object value, long defaultValue, String name) {
        long parsed = longValue(value, defaultValue);
        if (parsed <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return parsed;
    }

    private static int positiveInt(Object value, int defaultValue, String name) {
        long parsed = longValue(value, defaultValue);
        if (parsed <= 0 || parsed > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + " must be in [1, " + Integer.MAX_VALUE + "]");
        }
        return Math.toIntExact(parsed);
    }

    private static int nonNegativeInt(Object value, int defaultValue, String name) {
        long parsed = longValue(value, defaultValue);
        if (parsed < 0 || parsed > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + " must be in [0, " + Integer.MAX_VALUE + "]");
        }
        return Math.toIntExact(parsed);
    }

    private static long nonNegativeLong(Object value, long defaultValue, String name) {
        long parsed = longValue(value, defaultValue);
        if (parsed < 0) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return parsed;
    }

    private static int percentage(Object value, int defaultValue, String name) {
        long parsed = longValue(value, defaultValue);
        if (parsed <= 0 || parsed > 100) {
            throw new IllegalArgumentException(name + " must be in [1, 100]");
        }
        return Math.toIntExact(parsed);
    }

    private static long longValue(Object value, long defaultValue) {
        if (value == null || value.toString().isBlank()) {
            return defaultValue;
        }
        return value instanceof Number number
            ? number.longValue()
            : Long.parseLong(value.toString().trim());
    }

    private static Set<String> parseTopics(Object value) {
        if (value == null || value.toString().isBlank()) {
            return Set.of();
        }
        LinkedHashSet<String> result = new LinkedHashSet<>();
        Arrays.stream(value.toString().split(","))
            .map(String::trim)
            .filter(topic -> !topic.isEmpty())
            .forEach(result::add);
        return Collections.unmodifiableSet(result);
    }

    private static Pattern parsePattern(Object value) {
        if (value == null || value.toString().isBlank()) {
            return null;
        }
        try {
            return Pattern.compile(value.toString().trim());
        } catch (PatternSyntaxException e) {
            throw new IllegalArgumentException("Invalid " + TOPIC_PATTERN_CONFIG + ": " + value, e);
        }
    }

    /**
     * Resolve both flags once for the broker's single- and multi-partition append paths.
     * Leave brokers without a shared extension, unrelated plugins and legacy engines untouched.
     * The optional S3 module cannot be a compile-time dependency of storage.
     */
    public static Map<String, Boolean> brokerWalPipelineSettings(Map<String, ?> originals) {
        Object extension = originals.get(StorageExtensionLoader.STORAGE_EXTENSION_CLASS_CONFIG);
        if (extension == null) return Map.of();
        String name = extension instanceof Class<?> type ? type.getName() : extension.toString().trim();
        if (!SharedStorageExtension.class.getName().equals(name) &&
            !"org.apache.kafka.storage.internals.shared.s3.S3SharedStorageExtension".equals(name)) {
            return Map.of();
        }
        WalEngine engine = WalEngine.parse(originals.get(WAL_ENGINE_CONFIG));
        if (engine != WalEngine.PARALLEL_BLOCK) return Map.of();
        boolean async = asyncPartitionAppendEnabled(originals, engine);
        return Map.of(WAL_ASYNC_PARTITION_APPEND_CONFIG, async, WAL_EARLY_ACK_CONFIG, earlyAckEnabled(originals, async));
    }

    private static boolean asyncPartitionAppendEnabled(Map<String, ?> originals, WalEngine engine) {
        Object value = originals.get(WAL_ASYNC_PARTITION_APPEND_CONFIG);
        boolean enabled = value == null
            ? engine == WalEngine.PARALLEL_BLOCK && DEFAULT_WAL_ASYNC_PARTITION_APPEND
            : booleanValue(value, WAL_ASYNC_PARTITION_APPEND_CONFIG);
        if (enabled && engine != WalEngine.PARALLEL_BLOCK) {
            throw new IllegalArgumentException(WAL_ASYNC_PARTITION_APPEND_CONFIG + " requires " +
                WAL_ENGINE_CONFIG + "=parallel-block");
        }
        return enabled;
    }

    private static boolean earlyAckEnabled(Map<String, ?> originals, boolean asyncPartitionAppend) {
        Object value = originals.get(WAL_EARLY_ACK_CONFIG);
        boolean enabled = value == null
            ? asyncPartitionAppend && DEFAULT_WAL_EARLY_ACK
            : booleanValue(value, WAL_EARLY_ACK_CONFIG);
        if (enabled && !asyncPartitionAppend) {
            throw new IllegalArgumentException(WAL_EARLY_ACK_CONFIG + " requires " + WAL_ASYNC_PARTITION_APPEND_CONFIG);
        }
        return enabled;
    }

    private record WalPipelineConfiguration(boolean asyncPartitionAppend, boolean earlyAck, long blockLingerMs) {
    }

    private record TopicSelection(boolean legacyEnabled, Set<String> topics, Pattern pattern) {
    }

    private record ReadCacheConfiguration(int indexEntries, long dataBlockBytes) {
    }

    private record UploadConfiguration(
        long intervalMs,
        long maxLingerMs,
        int walPressurePercent,
        int maxInflight
    ) {
    }

    private record OrphanConfiguration(long cleanupIntervalMs, long graceMs) {
    }

    /** Physical WAL disk API. Direct I/O requires the aligned parallel-block layout. */
    public enum WalIoMode {
        NIO("nio"),
        AIO("aio"),
        DIRECT("direct");

        private final String configValue;

        WalIoMode(String configValue) {
            this.configValue = configValue;
        }

        public String configValue() {
            return configValue;
        }

        private static WalIoMode parse(Object value) {
            if (value == null || value.toString().isBlank()) {
                return DEFAULT_WAL_IO_MODE;
            }
            String normalized = value.toString().trim().toLowerCase(Locale.ROOT);
            for (WalIoMode mode : values()) {
                if (mode.configValue.equals(normalized)) {
                    return mode;
                }
            }
            throw new IllegalArgumentException(
                "Invalid " + WAL_IO_BACKEND_CONFIG + ": " + value + "; expected nio or aio or direct");
        }
    }

    public enum WalEngine {
        RING("ring"),
        PARALLEL_BLOCK("parallel-block"),
        ROTATING_FILE("rotating-file");

        private final String configValue;

        WalEngine(String configValue) {
            this.configValue = configValue;
        }

        public String configValue() {
            return configValue;
        }

        private static WalEngine parse(Object value) {
            if (value == null || value.toString().isBlank()) {
                return DEFAULT_WAL_ENGINE;
            }
            String normalized = value.toString().trim().toLowerCase(Locale.ROOT);
            for (WalEngine engine : values()) {
                if (engine.configValue.equals(normalized)) {
                    return engine;
                }
            }
            throw new IllegalArgumentException(
                "Invalid " + WAL_ENGINE_CONFIG + ": " + value + "; expected ring, parallel-block or rotating-file");
        }
    }
}
