/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.file.src;

import org.apache.flink.annotation.Internal;

import java.io.Serializable;
import java.time.Duration;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Settings describing how to do continuous file discovery and enumeration for the file source's
 * continuous discovery and streaming mode.
 */
@Internal
public final class ContinuousEnumerationSettings implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Default number of consecutive successful scans without a path before cleanup. */
    public static final int DEFAULT_MAX_ABSENT_ROUNDS_BEFORE_CLEANUP = 5;

    private final Duration discoveryInterval;

    private final int maxAbsentRoundsBeforeCleanup;

    public ContinuousEnumerationSettings(Duration discoveryInterval) {
        this(discoveryInterval, DEFAULT_MAX_ABSENT_ROUNDS_BEFORE_CLEANUP);
    }

    public ContinuousEnumerationSettings(
            Duration discoveryInterval, int maxAbsentRoundsBeforeCleanup) {
        this.discoveryInterval = checkNotNull(discoveryInterval);
        checkArgument(
                maxAbsentRoundsBeforeCleanup >= 0, "maxAbsentRoundsBeforeCleanup must be >= 0");
        this.maxAbsentRoundsBeforeCleanup = maxAbsentRoundsBeforeCleanup;
    }

    public Duration getDiscoveryInterval() {
        return discoveryInterval;
    }

    /** Returns the consecutive successful scan absence threshold; 0 disables cleanup. */
    public int getMaxAbsentRoundsBeforeCleanup() {
        return maxAbsentRoundsBeforeCleanup;
    }

    // ------------------------------------------------------------------------

    @Override
    public String toString() {
        return "ContinuousEnumerationSettings{"
                + "discoveryInterval="
                + discoveryInterval
                + ", maxAbsentRoundsBeforeCleanup="
                + maxAbsentRoundsBeforeCleanup
                + '}';
    }
}
