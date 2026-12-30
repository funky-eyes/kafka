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
package org.apache.kafka.storage.internals.log;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.storage.internals.shared.kafka.SharedStorageConfiguration;

import java.io.File;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Immutable startup snapshot shared by the extension and the broker's storage hooks. */
public record StorageExtensionContext(
    Map<String, ?> originals,
    List<File> liveLogDirs,
    int brokerId,
    Time time
) {
    public StorageExtensionContext {
        Objects.requireNonNull(originals, "originals");
        Objects.requireNonNull(liveLogDirs, "liveLogDirs");
        Objects.requireNonNull(time, "time");
        // Kafka originals may legally contain nullable values. Map.copyOf would reject them.
        Map<String, Object> snapshot = new LinkedHashMap<>(originals);
        // The broker's shared append hooks read this snapshot directly, without the plugin parser.
        snapshot.putAll(SharedStorageConfiguration.brokerWalPipelineSettings(snapshot));
        originals = Collections.unmodifiableMap(snapshot);
        liveLogDirs = List.copyOf(liveLogDirs);
        if (liveLogDirs.isEmpty()) {
            throw new IllegalArgumentException("liveLogDirs must not be empty");
        }
    }
}
