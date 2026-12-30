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
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.storage.internals.log.LogConfig;
import org.apache.kafka.storage.internals.log.StorageExtensionContext;
import org.apache.kafka.storage.internals.log.StorageExtensionLoader;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SharedStorageConfigurationTest {
    @Test
    void defaultsToRingWalWithSharedStorageDisabledForEveryTopic() {
        File logDir = TestUtils.tempDirectory();
        SharedStorageConfiguration config = SharedStorageConfiguration.from(context(Map.of(), logDir));
        Path kafkaLogDir = logDir.toPath().toAbsolutePath().normalize();
        Path expectedWalDir = kafkaLogDir
            .resolveSibling(kafkaLogDir.getFileName() + ".shared-storage")
            .resolve("broker-3")
            .resolve("wal")
            .normalize();

        assertEquals(SharedStorageConfiguration.WalEngine.RING, config.walEngine());
        assertFalse(config.walAsyncPartitionAppend());
        assertFalse(config.walEarlyAck());
        assertEquals(1L, config.walBlockLingerMs());
        assertEquals(SharedStorageConfiguration.DEFAULT_WAL_CAPACITY_BYTES, config.walCapacityBytes());
        assertEquals(SharedStorageConfiguration.DEFAULT_WAL_SEGMENT_BYTES, config.walSegmentBytes());
        assertEquals(SharedStorageConfiguration.DEFAULT_WAL_ADMISSION_MAX_GROUPS,
            config.walAdmissionMaxGroups());
        assertEquals(SharedStorageConfiguration.DEFAULT_WAL_ADMISSION_MAX_BYTES,
            config.walAdmissionMaxBytes());
        assertEquals(SharedStorageConfiguration.DEFAULT_OBJECT_TARGET_BYTES, config.objectTargetBytes());
        assertEquals(SharedStorageConfiguration.DEFAULT_READ_INDEX_CACHE_ENTRIES, config.readIndexCacheEntries());
        assertEquals(SharedStorageConfiguration.DEFAULT_READ_DATA_BLOCK_CACHE_BYTES, config.readDataBlockCacheBytes());
        assertEquals(SharedStorageConfiguration.DEFAULT_UPLOAD_INTERVAL_MS, config.uploadIntervalMs());
        assertEquals(SharedStorageConfiguration.DEFAULT_ORPHAN_CLEANUP_INTERVAL_MS, config.orphanCleanupIntervalMs());
        assertEquals(SharedStorageConfiguration.DEFAULT_ORPHAN_GRACE_MS, config.orphanGraceMs());
        assertEquals(expectedWalDir, config.walDir());
        assertFalse(config.walDir().startsWith(kafkaLogDir));
        assertEquals(kafkaLogDir.getParent(), config.walDir().getParent().getParent().getParent());
        assertFalse(config.useSharedStorage("events"));
        assertFalse(config.useSharedStorage("events", new LogConfig(Map.of())));
        assertFalse(config.useSharedStorage("__consumer_offsets"));
        assertFalse(config.useSharedStorage("__transaction_state"));
        assertFalse(config.useSharedStorage("__shared_storage_metadata"));
    }

    @Test
    void blockLingerIsBoundedAndAcceptsZero() {
        File logDir = TestUtils.tempDirectory();
        for (long value : List.of(0L, 5L, 1_000L)) {
            var config = SharedStorageConfiguration.from(context(Map.of(
                SharedStorageConfiguration.WAL_BLOCK_LINGER_MS_CONFIG, value), logDir));
            assertEquals(value, config.walBlockLingerMs());
        }
        for (long value : List.of(-1L, 1_001L)) {
            assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(Map.of(
                SharedStorageConfiguration.WAL_BLOCK_LINGER_MS_CONFIG, value), logDir)));
        }
    }

    @Test
    void asyncPartitionAppendRequiresExplicitParallelBlockWal() {
        File logDir = TestUtils.tempDirectory();
        assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(Map.of(
            SharedStorageConfiguration.WAL_ASYNC_PARTITION_APPEND_CONFIG, true), logDir)));
        var config = SharedStorageConfiguration.from(context(Map.of(
            SharedStorageConfiguration.WAL_ENGINE_CONFIG, "parallel-block",
            SharedStorageConfiguration.WAL_ASYNC_PARTITION_APPEND_CONFIG, true), logDir));
        assertTrue(config.walAsyncPartitionAppend());
        assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(Map.of(
            SharedStorageConfiguration.WAL_ENGINE_CONFIG, "parallel-block",
            SharedStorageConfiguration.WAL_ASYNC_PARTITION_APPEND_CONFIG, "yes"), logDir)));
    }

    @Test
    void earlyAckRequiresAnEnabledAsyncPipeline() {
        File logDir = TestUtils.tempDirectory();
        assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(Map.of(
            SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG, true), logDir)));
        assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(Map.of(
            SharedStorageConfiguration.WAL_ENGINE_CONFIG, "parallel-block",
            SharedStorageConfiguration.WAL_ASYNC_PARTITION_APPEND_CONFIG, false,
            SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG, true), logDir)));
        assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(Map.of(
            SharedStorageConfiguration.WAL_ENGINE_CONFIG, "parallel-block",
            SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG, "yes"), logDir)));
        var config = SharedStorageConfiguration.from(context(Map.of(
            SharedStorageConfiguration.WAL_ENGINE_CONFIG, "parallel-block",
            SharedStorageConfiguration.WAL_ASYNC_PARTITION_APPEND_CONFIG, true,
            SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG, true), logDir));
        assertTrue(config.walEarlyAck());
    }

    @Test
    void parallelBlockDefaultsApplyEvenWhenTheExtensionParsesSettingsDirectly() {
        var config = SharedStorageConfiguration.from(context(
            Map.of(SharedStorageConfiguration.WAL_ENGINE_CONFIG, "parallel-block"), TestUtils.tempDirectory()));
        assertTrue(config.walAsyncPartitionAppend());
        assertTrue(config.walEarlyAck());
        assertFalse(config.legacySelectorsEnabled());
    }

    @Test
    void brokerSnapshotAndSharedLogUseTheSamePipelineSettings() {
        File logDir = TestUtils.tempDirectory();
        var originals = new HashMap<String, Object>();
        originals.put(StorageExtensionLoader.STORAGE_EXTENSION_CLASS_CONFIG, SharedStorageExtension.class);
        originals.put(SharedStorageConfiguration.WAL_ENGINE_CONFIG, " PARALLEL-BLOCK ");
        originals.put("nullable", null);
        var defaults = context(originals, logDir);
        assertPipeline(defaults, true, true);
        assertFalse(originals.containsKey(SharedStorageConfiguration.WAL_ASYNC_PARTITION_APPEND_CONFIG));
        assertFalse(originals.containsKey(SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG));
        assertTrue(defaults.originals().containsKey("nullable"));
        assertNull(defaults.originals().get("nullable"));
        assertThrows(UnsupportedOperationException.class, () -> defaults.originals().clear());

        originals.put(StorageExtensionLoader.STORAGE_EXTENSION_CLASS_CONFIG, SharedStorageExtension.class.getName());
        originals.put(SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG, " FALSE ");
        assertPipeline(context(originals, logDir), true, false);
        originals.put(SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG, true);
        assertPipeline(context(originals, logDir), true, true);
        originals.put(SharedStorageConfiguration.WAL_ASYNC_PARTITION_APPEND_CONFIG, false);
        assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(originals, logDir)));
        originals.remove(SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG);
        assertPipeline(context(originals, logDir), false, false);
        originals.put(SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG, false);
        assertPipeline(context(originals, logDir), false, false);
        assertPipeline(defaults, true, true);
    }

    @Test
    void leavesLegacyEnginesAndOtherBrokerContextsUntouched() {
        File logDir = TestUtils.tempDirectory();
        for (String engine : List.of("ring", "rotating-file")) {
            var input = Map.of(StorageExtensionLoader.STORAGE_EXTENSION_CLASS_CONFIG, SharedStorageExtension.class.getName(),
                SharedStorageConfiguration.WAL_ENGINE_CONFIG, engine);
            var startup = context(input, logDir);
            assertEquals(input, startup.originals());
            var config = SharedStorageConfiguration.from(startup);
            assertFalse(config.walAsyncPartitionAppend());
            assertFalse(config.walEarlyAck());
        }
        var noExtension = Map.of(SharedStorageConfiguration.WAL_ENGINE_CONFIG, "parallel-block");
        assertEquals(noExtension, context(noExtension, logDir).originals());
        var otherExtension = Map.of(StorageExtensionLoader.STORAGE_EXTENSION_CLASS_CONFIG, "example.OtherStorage",
            SharedStorageConfiguration.WAL_ENGINE_CONFIG, "parallel-block");
        assertEquals(otherExtension, context(otherExtension, logDir).originals());
    }

    private static void assertPipeline(StorageExtensionContext context, boolean async, boolean early) {
        // ReplicaManager checks the snapshot directly, before invoking either shared append path.
        assertEquals(async, Boolean.parseBoolean(String.valueOf(
            context.originals().get(SharedStorageConfiguration.WAL_ASYNC_PARTITION_APPEND_CONFIG))));
        assertEquals(early, Boolean.parseBoolean(String.valueOf(
            context.originals().get(SharedStorageConfiguration.WAL_EARLY_ACK_CONFIG))));
        var config = SharedStorageConfiguration.from(context);
        assertEquals(async, config.walAsyncPartitionAppend());
        assertEquals(early, config.walEarlyAck());
    }

    @Test
    void parsesRotatingFileWalAsExplicitRollbackBackend() {
        Map<String, Object> originals = Map.of(
            SharedStorageConfiguration.WAL_ENGINE_CONFIG,
            "rotating-file"
        );
        SharedStorageConfiguration config = SharedStorageConfiguration.from(
            context(originals, TestUtils.tempDirectory())
        );

        assertEquals(SharedStorageConfiguration.WalEngine.ROTATING_FILE, config.walEngine());
    }

    @Test
    void supportsJavaNioOrAioForEitherWalLayout() {
        File logDir = TestUtils.tempDirectory();
        for (String engine : List.of("ring", "rotating-file")) {
            for (String mode : List.of("nio", "aio")) {
                SharedStorageConfiguration config = SharedStorageConfiguration.from(context(
                    Map.of(SharedStorageConfiguration.WAL_ENGINE_CONFIG, engine,
                        SharedStorageConfiguration.WAL_IO_BACKEND_CONFIG, mode), logDir));
                assertEquals(mode, config.walIoMode().configValue());
            }
        }
    }

    @Test
    void rejectsBioOrUnknownWalIoBackend() {
        File logDir = TestUtils.tempDirectory();
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () ->
            SharedStorageConfiguration.from(context(Map.of(
                SharedStorageConfiguration.WAL_IO_BACKEND_CONFIG, "bio"), logDir)));
        assertTrue(error.getMessage().contains("expected nio or aio or direct"));
    }

    @Test
    void rejectsInvalidWalAdmissionLimits() {
        File logDir = TestUtils.tempDirectory();
        assertTrue(assertThrows(IllegalArgumentException.class, () ->
            SharedStorageConfiguration.from(context(Map.of(
                SharedStorageConfiguration.WAL_ADMISSION_MAX_GROUPS_CONFIG, 0), logDir)))
            .getMessage().contains(SharedStorageConfiguration.WAL_ADMISSION_MAX_GROUPS_CONFIG));
        assertTrue(assertThrows(IllegalArgumentException.class, () ->
            SharedStorageConfiguration.from(context(Map.of(
                SharedStorageConfiguration.WAL_ADMISSION_MAX_BYTES_CONFIG, -1), logDir)))
            .getMessage().contains(SharedStorageConfiguration.WAL_ADMISSION_MAX_BYTES_CONFIG));
    }

    @Test
    void rejectsUnknownWalEngine() {
        Map<String, Object> originals = Map.of(
            SharedStorageConfiguration.WAL_ENGINE_CONFIG,
            "unknown"
        );

        IllegalArgumentException error = assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(originals, TestUtils.tempDirectory()))
        );
        assertTrue(error.getMessage().contains(SharedStorageConfiguration.WAL_ENGINE_CONFIG));
    }

    @Test
    void explicitWalDirectoryMustNotBeNestedInsideAnyKafkaLogRoot() {
        File firstLogDir = TestUtils.tempDirectory();
        File secondLogDir = TestUtils.tempDirectory();
        Path nestedWalDir = secondLogDir.toPath().resolve(".shared-wal");
        Map<String, Object> originals = Map.of(
            SharedStorageConfiguration.WAL_DIR_CONFIG,
            nestedWalDir.toString()
        );
        StorageExtensionContext context = new StorageExtensionContext(
            originals,
            List.of(firstLogDir, secondLogDir),
            3,
            Time.SYSTEM
        );

        IllegalArgumentException error = assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context)
        );
        assertTrue(error.getMessage().contains("must be outside every Kafka log directory"));
    }

    @Test
    void explicitSiblingWalDirectoryIsAccepted() {
        File logDir = TestUtils.tempDirectory();
        Path kafkaLogDir = logDir.toPath().toAbsolutePath().normalize();
        Path siblingWalDir = kafkaLogDir.resolveSibling("dedicated-shared-wal");
        SharedStorageConfiguration config = SharedStorageConfiguration.from(context(
            Map.of(SharedStorageConfiguration.WAL_DIR_CONFIG, siblingWalDir.toString()),
            logDir
        ));

        assertEquals(siblingWalDir, config.walDir());
    }

    @Test
    void combinesExactAndPatternSelectors() {
        Map<String, Object> originals = new HashMap<>();
        originals.put(SharedStorageConfiguration.LEGACY_SELECTORS_ENABLED_CONFIG, true);
        originals.put(SharedStorageConfiguration.TOPICS_CONFIG, "orders, payments");
        originals.put(SharedStorageConfiguration.TOPIC_PATTERN_CONFIG, "cdc-.*");
        SharedStorageConfiguration config = SharedStorageConfiguration.from(
            context(originals, TestUtils.tempDirectory())
        );

        assertTrue(config.useSharedStorage("orders"));
        assertTrue(config.useSharedStorage("payments"));
        assertTrue(config.useSharedStorage("cdc-users"));
        assertFalse(config.useSharedStorage("audit"));
        assertFalse(config.useSharedStorage("__internal"));
    }

    @Test
    void topicConfigOverridesOnlyExplicitLegacySelection() {
        SharedStorageConfiguration config = SharedStorageConfiguration.from(context(
            Map.of(SharedStorageConfiguration.LEGACY_SELECTORS_ENABLED_CONFIG, true), TestUtils.tempDirectory()));
        assertTrue(config.useSharedStorage("events", new LogConfig(Map.of())));
        assertFalse(config.useSharedStorage("events", new LogConfig(
            Map.of(TopicConfig.SHARED_STORAGE_ENABLE_CONFIG, false))));
        assertTrue(config.useSharedStorage("events", new LogConfig(
            Map.of(TopicConfig.SHARED_STORAGE_ENABLE_CONFIG, true))));
        assertThrows(IllegalArgumentException.class, () -> config.useSharedStorage("__consumer_offsets",
            new LogConfig(Map.of(TopicConfig.SHARED_STORAGE_ENABLE_CONFIG, true))));
    }

    @Test
    void brokerSelectorsCannotEnableSharedStorageWithoutExplicitLegacyMode() {
        for (String selector : List.of(SharedStorageConfiguration.TOPICS_CONFIG,
            SharedStorageConfiguration.TOPIC_PATTERN_CONFIG)) {
            assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(
                Map.of(selector, "events"), TestUtils.tempDirectory())));
        }
        assertThrows(IllegalArgumentException.class, () -> SharedStorageConfiguration.from(context(
            Map.of(SharedStorageConfiguration.LEGACY_SELECTORS_ENABLED_CONFIG, "treu"), TestUtils.tempDirectory())));
    }

    @Test
    void parsesExplicitReadUploadAndCleanupTuning() {
        Map<String, Object> originals = new HashMap<>();
        originals.put(SharedStorageConfiguration.OBJECT_TARGET_BYTES_CONFIG, "67108864");
        originals.put(SharedStorageConfiguration.WAL_ADMISSION_MAX_GROUPS_CONFIG, 256);
        originals.put(SharedStorageConfiguration.WAL_ADMISSION_MAX_BYTES_CONFIG, "16777216");
        originals.put(SharedStorageConfiguration.READ_INDEX_CACHE_ENTRIES_CONFIG, "256");
        originals.put(SharedStorageConfiguration.READ_DATA_BLOCK_CACHE_BYTES_CONFIG, 128L * 1024 * 1024);
        originals.put(SharedStorageConfiguration.UPLOAD_INTERVAL_MS_CONFIG, 250L);
        originals.put(SharedStorageConfiguration.ORPHAN_CLEANUP_INTERVAL_MS_CONFIG, 5_000L);
        originals.put(SharedStorageConfiguration.ORPHAN_GRACE_MS_CONFIG, "120000");

        SharedStorageConfiguration config = SharedStorageConfiguration.from(
            context(originals, TestUtils.tempDirectory())
        );

        assertEquals(64L * 1024 * 1024, config.objectTargetBytes());
        assertEquals(256, config.walAdmissionMaxGroups());
        assertEquals(16L * 1024 * 1024, config.walAdmissionMaxBytes());
        assertEquals(256, config.readIndexCacheEntries());
        assertEquals(128L * 1024 * 1024, config.readDataBlockCacheBytes());
        assertEquals(250L, config.uploadIntervalMs());
        assertEquals(5_000L, config.orphanCleanupIntervalMs());
        assertEquals(120_000L, config.orphanGraceMs());
    }

    @Test
    void allowsDisablingRemoteReadCaches() {
        Map<String, Object> originals = Map.of(
            SharedStorageConfiguration.READ_INDEX_CACHE_ENTRIES_CONFIG, 0,
            SharedStorageConfiguration.READ_DATA_BLOCK_CACHE_BYTES_CONFIG, 0L
        );

        SharedStorageConfiguration config = SharedStorageConfiguration.from(
            context(originals, TestUtils.tempDirectory())
        );

        assertEquals(0, config.readIndexCacheEntries());
        assertEquals(0L, config.readDataBlockCacheBytes());
    }

    @Test
    void validatesWalCapacityAndSegmentSizeForRotatingBackend() {
        Map<String, Object> originals = new HashMap<>();
        originals.put(SharedStorageConfiguration.WAL_ENGINE_CONFIG, "rotating-file");
        originals.put(SharedStorageConfiguration.WAL_CAPACITY_BYTES_CONFIG, 1024L);
        originals.put(SharedStorageConfiguration.WAL_SEGMENT_BYTES_CONFIG, 2048L);

        assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(originals, TestUtils.tempDirectory()))
        );
    }

    @Test
    void ringBackendIgnoresLegacySegmentSizeRelationship() {
        Map<String, Object> originals = new HashMap<>();
        originals.put(SharedStorageConfiguration.WAL_ENGINE_CONFIG, "ring");
        originals.put(SharedStorageConfiguration.WAL_CAPACITY_BYTES_CONFIG, 16_384L);
        originals.put(SharedStorageConfiguration.WAL_SEGMENT_BYTES_CONFIG, 65_536L);

        SharedStorageConfiguration config = SharedStorageConfiguration.from(
            context(originals, TestUtils.tempDirectory())
        );
        assertEquals(SharedStorageConfiguration.WalEngine.RING, config.walEngine());
        assertEquals(16_384L, config.walCapacityBytes());
        assertEquals(65_536L, config.walSegmentBytes());
    }

    @Test
    void rejectsInvalidReadCacheTuning() {
        File logDir = TestUtils.tempDirectory();

        Map<String, Object> negativeIndexEntries = new HashMap<>();
        negativeIndexEntries.put(SharedStorageConfiguration.READ_INDEX_CACHE_ENTRIES_CONFIG, -1);
        assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(negativeIndexEntries, logDir))
        );

        Map<String, Object> excessiveIndexEntries = new HashMap<>();
        excessiveIndexEntries.put(
            SharedStorageConfiguration.READ_INDEX_CACHE_ENTRIES_CONFIG,
            (long) Integer.MAX_VALUE + 1
        );
        assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(excessiveIndexEntries, logDir))
        );

        Map<String, Object> negativeDataBlockBytes = new HashMap<>();
        negativeDataBlockBytes.put(SharedStorageConfiguration.READ_DATA_BLOCK_CACHE_BYTES_CONFIG, -1L);
        assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(negativeDataBlockBytes, logDir))
        );
    }

    @Test
    void rejectsNonPositiveUploadAndCleanupTuning() {
        File logDir = TestUtils.tempDirectory();
        Map<String, Object> targetBytes = new HashMap<>();
        targetBytes.put(SharedStorageConfiguration.OBJECT_TARGET_BYTES_CONFIG, 0L);
        assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(targetBytes, logDir))
        );

        Map<String, Object> interval = new HashMap<>();
        interval.put(SharedStorageConfiguration.UPLOAD_INTERVAL_MS_CONFIG, -1L);
        assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(interval, logDir))
        );

        Map<String, Object> cleanupInterval = new HashMap<>();
        cleanupInterval.put(SharedStorageConfiguration.ORPHAN_CLEANUP_INTERVAL_MS_CONFIG, 0L);
        assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(cleanupInterval, logDir))
        );

        Map<String, Object> grace = new HashMap<>();
        grace.put(SharedStorageConfiguration.ORPHAN_GRACE_MS_CONFIG, -1L);
        assertThrows(
            IllegalArgumentException.class,
            () -> SharedStorageConfiguration.from(context(grace, logDir))
        );
    }

    private static StorageExtensionContext context(Map<String, ?> originals, File logDir) {
        return new StorageExtensionContext(originals, List.of(logDir), 3, Time.SYSTEM);
    }
}
