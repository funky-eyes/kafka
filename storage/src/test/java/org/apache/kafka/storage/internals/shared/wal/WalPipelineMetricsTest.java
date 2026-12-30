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
package org.apache.kafka.storage.internals.shared.wal;

import org.junit.jupiter.api.Test;

import java.util.HashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalPipelineMetricsTest {
    @Test
    void sharedBarrierContributesOnceAndGaugesAreBounded() {
        var metrics = new WalPipelineMetrics();
        metrics.record(WalPipelineMetrics.Stage.DATA_FORCE, 7);
        metrics.record(WalPipelineMetrics.Stage.CHECKPOINT_FORCE, 3);
        metrics.record(WalPipelineMetrics.Stage.SHARED_FORCE, 11);
        var stats = metrics.durabilityStats(2, 4, 100, 3);
        assertEquals(21, stats.durabilityBarrierNanos());
        assertEquals(18, stats.durabilityDataForceNanos());
        assertEquals(14, stats.durabilityCheckpointForceNanos());
        assertEquals(11, stats.maxDurabilityBarrierNanos());
        for (int i = 0; i < 99; i++) metrics.record(WalPipelineMetrics.Stage.LOG_LOCK, 12);
        metrics.record(WalPipelineMetrics.Stage.LOG_LOCK, 1_000_000L);
        var gauges = new HashMap<String, Long>();
        metrics.forEachGauge((name, value) -> gauges.put(name, value.getAsLong()));
        assertEquals(15L, gauges.get("WalTrackedLogLockWaitP99UpperBoundNanos").longValue());
        assertEquals(0L, gauges.get("WalFollowerDurableWaitP99UpperBoundNanos").longValue());
    }

    @Test
    void followerHintRestoresOuterContextOnFailure() {
        assertFalse(WalAppendContext.isFollower());
        try (var outer = WalAppendContext.follower()) {
            assertTrue(WalAppendContext.isFollower());
            assertThrows(IllegalStateException.class, () -> {
                try (var inner = WalAppendContext.follower()) {
                    outer.close();
                }
            });
            assertTrue(WalAppendContext.isFollower());
        }
        assertFalse(WalAppendContext.isFollower());
    }
}
