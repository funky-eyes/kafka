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
package org.apache.kafka.storage.internals.shared;

import org.apache.kafka.storage.internals.shared.metadata.SharedPartitionId;
import org.apache.kafka.storage.internals.shared.wal.WalLocation;
import org.apache.kafka.storage.internals.shared.wal.WalRecord;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConfirmedBatchBufferTest {
    private static final SharedPartitionId PARTITION = new SharedPartitionId(1, 2, 3);
    private static final int WEIGHT = 193; // One payload byte and the entry allowance.

    @Test
    void eitherRoleCanBorrowIdleBudgetAndFollowersRotateFirstUnderPressure() {
        var buffer = new ConfirmedBatchBuffer(4 * WEIGHT);
        for (int i = 0; i < 4; i++) keep(buffer, i, true);
        assertEquals(4 * WEIGHT, buffer.residentBytes(true));
        for (int i = 4; i < 8; i++) keep(buffer, i, false);
        assertEquals(WEIGHT, buffer.residentBytes(true));
        assertEquals(3 * WEIGHT, buffer.residentBytes(false));
        assertEquals(3 * WEIGHT, buffer.evictedBytes(true));
        assertEquals(WEIGHT, buffer.evictedBytes(false));
        assertNull(buffer.get(PARTITION, location(4)));

        keep(buffer, 8, true);
        assertNull(buffer.get(PARTITION, location(3)));
        assertEquals(4 * WEIGHT, buffer.evictedBytes(true));
        for (int i = 5; i <= 8; i++) {
            assertEquals(i, buffer.get(PARTITION, location(i)).payload().get());
        }
        buffer.clear();
        for (int i = 0; i < 4; i++) keep(buffer, i, false);
        assertEquals(4 * WEIGHT, buffer.residentBytes(false));
        assertEquals(0, buffer.residentBytes(true));
    }

    @Test
    void retirementAndGenerationCoverBothWindowsEvenWithOutOfOrderCompletions() {
        var buffer = new ConfirmedBatchBuffer(4 * WEIGHT);
        long generation = buffer.generation();
        keep(buffer, 3, true);
        keep(buffer, 2, false);
        keep(buffer, 1, true);
        keep(buffer, 0, false);
        buffer.retireBefore(location(2).walOffset());
        assertEquals(WEIGHT, buffer.residentBytes(false));
        assertEquals(WEIGHT, buffer.residentBytes(true));
        assertFalse(buffer.retain(PARTITION, location(1), record(1), generation, true));
        assertNull(buffer.get(PARTITION, location(0)));
        assertNull(buffer.get(PARTITION, location(1)));
        assertEquals(0, buffer.evictedBytes(true));
        assertEquals(0, buffer.evictedBytes(false));

        var replacement = record(3);
        assertTrue(buffer.retain(PARTITION, location(3), replacement, generation, false));
        assertSame(replacement, buffer.get(PARTITION, location(3)));
        assertEquals(0, buffer.residentBytes(true));
        assertEquals(2 * WEIGHT, buffer.bytes());
        buffer.clear();
        assertFalse(buffer.retain(PARTITION, location(2), record(2), generation, false));
        assertFalse(buffer.retain(PARTITION, location(3), record(3), generation, true));
        assertEquals(0, buffer.bytes());
    }

    @Test
    void oversizedFollowerCanBorrowIdleBudgetButCannotDisplacePreferredData() {
        var buffer = new ConfirmedBatchBuffer(4 * WEIGHT);
        var large = new WalLocation(1000, 640, 3, 9, 9);
        var record = WalRecord.data(1, 2, 3, 3, 9, 9, new byte[580]);
        assertTrue(buffer.canKeepFollower(large));
        assertTrue(buffer.retain(PARTITION, large, record, buffer.generation(), true));
        assertEquals(4 * WEIGHT, buffer.bytes());
        keep(buffer, 1, false);
        assertFalse(buffer.canKeepFollower(large));
        assertFalse(buffer.retain(PARTITION, large, record, buffer.generation(), true));
        assertEquals(WEIGHT, buffer.bytes());
        assertEquals(1, buffer.get(PARTITION, location(1)).payload().get());
        assertTrue(buffer.retain(PARTITION, large, record, buffer.generation(), false));
        keep(buffer, 2, true);
        assertSame(record, buffer.get(PARTITION, large));
        assertEquals(4 * WEIGHT, buffer.bytes());
    }

    private static void keep(ConfirmedBatchBuffer buffer, int offset, boolean follower) {
        assertTrue(buffer.retain(PARTITION, location(offset), record(offset), buffer.generation(), follower));
        assertTrue(buffer.bytes() <= 4 * WEIGHT);
    }

    private static WalLocation location(int offset) {
        return new WalLocation(100L * offset, 61, 3, offset, offset);
    }

    private static WalRecord record(int offset) {
        return WalRecord.data(1, 2, 3, 3, offset, offset, new byte[] {(byte) offset});
    }
}
