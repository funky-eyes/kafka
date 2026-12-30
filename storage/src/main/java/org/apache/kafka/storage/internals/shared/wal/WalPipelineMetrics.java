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

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;

/**
 * Broker-local diagnostics. Durations use monotonic time and fixed power-of-two buckets.
 * Nothing in the admission, visibility or durability protocol depends on these observations.
 */
public final class WalPipelineMetrics {
    public enum Stage {
        LOG_LOCK("TrackedLogLockWait"),
        ADMISSION_LOCK("AdmissionLockWait"),
        ASSEMBLER_DELAY("AssemblerDelay"),
        SEALED_WAIT("SealedQueueWait"),
        OPEN_TO_SEAL("OpenToSeal"),
        WRITE_TO_FORCE("WriteToForceStart"),
        DATA_FORCE("DataOnlyForce"),
        CHECKPOINT_FORCE("CheckpointOnlyForce"),
        SHARED_FORCE("SharedForce"),
        TAIL_TO_CALLBACK("TailToCallback"),
        FOLLOWER_WAIT("FollowerDurableWait");

        private final String name;

        Stage(String name) {
            this.name = "Wal" + name;
        }
    }

    public enum Event {
        LEADER_TRACKED("TrackedLeaderAppend"),
        LEADER_SYNC("SynchronousLeaderAppend"),
        CLIENT_TRACKED("TrackedClientAppend"),
        CLIENT_SYNC("SynchronousClientAppend"),
        CLIENT_DUPLICATE("TrackedClientDuplicate"),
        FOLLOWER("FollowerAppend"),
        NO_RESERVATION("TrackedWithoutReservation"),
        ADMITTED("GroupAdmitted"),
        REJECTED("GroupRejected"),
        FAILED("AdmittedGroupFailed"),
        OPEN("OpenReservation"),
        GROW("OpenGrowthAttempt"),
        LOCKED_GROW("LockedOpenGrowth");

        private final String name;

        Event(String name) {
            this.name = "Wal" + name + "Count";
        }
    }

    private static final class Timing {
        private final LongAdder count = new LongAdder();
        private final LongAdder total = new LongAdder();
        private final AtomicLong max = new AtomicLong();
        private final AtomicLongArray buckets = new AtomicLongArray(Long.SIZE);

        void record(long nanos) {
            int bucket = Long.SIZE - Long.numberOfLeadingZeros(nanos);
            buckets.incrementAndGet(bucket);
            total.add(nanos);
            if (nanos > max.get()) max.accumulateAndGet(nanos, Math::max);
            count.increment();
        }

        // Approximate, cumulative P99. Compute only at scrape time, never on a request thread.
        long p99UpperBound() {
            long samples = count.sum();
            if (samples == 0) return 0;
            long rank = samples - samples / 100;
            for (int i = 0; i < Long.SIZE - 1; i++) {
                rank -= buckets.get(i);
                if (rank <= 0) return (1L << i) - 1;
            }
            return Long.MAX_VALUE;
        }
    }

    private final Timing[] timings = new Timing[Stage.values().length];
    private final LongAdder[] events = new LongAdder[Event.values().length];

    public WalPipelineMetrics() {
        for (Stage stage : Stage.values()) timings[stage.ordinal()] = new Timing();
        for (Event event : Event.values()) events[event.ordinal()] = new LongAdder();
    }

    public void record(Stage stage, long nanos) {
        timings[stage.ordinal()].record(Math.max(0L, nanos));
    }

    public void increment(Event event) {
        events[event.ordinal()].increment();
    }

    public void forEachGauge(BiConsumer<String, LongSupplier> consumer) {
        for (Stage stage : Stage.values()) {
            Timing timing = timings[stage.ordinal()];
            consumer.accept(stage.name + "Count", timing.count::sum);
            consumer.accept(stage.name + "Nanos", timing.total::sum);
            consumer.accept(stage.name + "P99UpperBoundNanos", timing::p99UpperBound);
        }
        for (Event event : Event.values()) consumer.accept(event.name, events[event.ordinal()]::sum);
    }

    WalDurabilityStats durabilityStats(long cohorts, long groups, long bytes, long maxGroups) {
        Timing data = timings[Stage.DATA_FORCE.ordinal()];
        Timing checkpoint = timings[Stage.CHECKPOINT_FORCE.ordinal()];
        Timing shared = timings[Stage.SHARED_FORCE.ordinal()];
        long dataTime = data.total.sum();
        long checkpointTime = checkpoint.total.sum();
        long sharedTime = shared.total.sum();
        long dataMax = Math.max(data.max.get(), shared.max.get());
        long checkpointMax = Math.max(checkpoint.max.get(), shared.max.get());
        // The existing category gauges include shared forces. The aggregate counts each call only once.
        return new WalDurabilityStats(cohorts, groups, bytes, dataTime + checkpointTime + sharedTime,
            dataTime + sharedTime, checkpointTime + sharedTime, Math.max(dataMax, checkpointMax),
            dataMax, checkpointMax, maxGroups, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    }
}
