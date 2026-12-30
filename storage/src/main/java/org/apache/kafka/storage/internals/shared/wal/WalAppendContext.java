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

/**
 * Marks synchronous follower appends only. Async work must capture this hint at submission.
 * Unmarked calls include leaders and direct storage clients. This hint never grants visibility.
 */
public final class WalAppendContext implements AutoCloseable {
    private static final ThreadLocal<WalAppendContext> CURRENT = new ThreadLocal<>();

    private final WalAppendContext previous;

    private WalAppendContext() {
        previous = CURRENT.get();
        CURRENT.set(this);
    }

    public static WalAppendContext follower() {
        return new WalAppendContext();
    }

    public static boolean isFollower() {
        return CURRENT.get() != null;
    }

    @Override
    public void close() {
        if (CURRENT.get() != this) throw new IllegalStateException("WAL append contexts must close in order");
        if (previous == null) CURRENT.remove();
        else CURRENT.set(previous);
    }
}
