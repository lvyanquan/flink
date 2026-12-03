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

package org.apache.flink.connector.file.src.impl;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SupportsBatchSnapshot;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.PendingSplitsCheckpoint;
import org.apache.flink.connector.file.src.assigners.FileSplitAssigner;
import org.apache.flink.connector.file.src.enumerate.FileEnumerator;
import org.apache.flink.core.fs.Path;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** A continuously monitoring enumerator. */
@Internal
public class ContinuousFileSplitEnumerator
        implements SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>,
                SupportsBatchSnapshot {

    private static final Logger LOG = LoggerFactory.getLogger(ContinuousFileSplitEnumerator.class);

    private final SplitEnumeratorContext<FileSourceSplit> context;

    private final FileSplitAssigner splitAssigner;

    private final FileEnumerator enumerator;

    private final HashSet<Path> pathsAlreadyProcessed;

    private final LinkedHashMap<Integer, String> readersAwaitingSplit;

    private final Path[] paths;

    private final long discoveryInterval;

    private final int maxAbsentRoundsBeforeCleanup;

    private final Map<Path, Integer> absentCounters;

    // ------------------------------------------------------------------------

    /** Creates a continuous enumerator with absent-path cleanup disabled. */
    public ContinuousFileSplitEnumerator(
            SplitEnumeratorContext<FileSourceSplit> context,
            FileEnumerator enumerator,
            FileSplitAssigner splitAssigner,
            Path[] paths,
            Collection<Path> alreadyDiscoveredPaths,
            long discoveryInterval) {
        this(
                context,
                enumerator,
                splitAssigner,
                paths,
                alreadyDiscoveredPaths,
                discoveryInterval,
                0);
    }

    public ContinuousFileSplitEnumerator(
            SplitEnumeratorContext<FileSourceSplit> context,
            FileEnumerator enumerator,
            FileSplitAssigner splitAssigner,
            Path[] paths,
            Collection<Path> alreadyDiscoveredPaths,
            long discoveryInterval,
            int maxAbsentRoundsBeforeCleanup) {

        checkArgument(discoveryInterval > 0L);
        checkArgument(
                maxAbsentRoundsBeforeCleanup >= 0, "maxAbsentRoundsBeforeCleanup must be >= 0");
        this.context = checkNotNull(context);
        this.enumerator = checkNotNull(enumerator);
        this.splitAssigner = checkNotNull(splitAssigner);
        this.paths = paths;
        this.discoveryInterval = discoveryInterval;
        this.maxAbsentRoundsBeforeCleanup = maxAbsentRoundsBeforeCleanup;
        this.pathsAlreadyProcessed = new HashSet<>(alreadyDiscoveredPaths);
        this.absentCounters = new HashMap<>();
        this.readersAwaitingSplit = new LinkedHashMap<>();
    }

    @Override
    public void start() {
        LOG.info(
                "Starting continuous file discovery every {} ms with absent-path cleanup threshold {} (0 disables cleanup)",
                discoveryInterval,
                maxAbsentRoundsBeforeCleanup);
        context.callAsync(
                () -> enumerator.enumerateSplits(paths, 1),
                this::processDiscoveredSplits,
                discoveryInterval,
                discoveryInterval);
    }

    @Override
    public void close() throws IOException {
        // no resources to close
    }

    @Override
    public void addReader(int subtaskId) {
        // this source is purely lazy-pull-based, nothing to do upon registration
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        readersAwaitingSplit.put(subtaskId, requesterHostname);
        assignSplits();
    }

    @Override
    public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
        LOG.error("Received unrecognized event: {}", sourceEvent);
    }

    @Override
    public void addSplitsBack(List<FileSourceSplit> splits, int subtaskId) {
        LOG.debug("File Source Enumerator adds splits back: {}", splits);
        if (maxAbsentRoundsBeforeCleanup == 0) {
            splitAssigner.addSplits(splits);
        } else {
            final List<FileSourceSplit> nonStaleSplits =
                    splits.stream()
                            .filter(split -> pathsAlreadyProcessed.contains(split.path()))
                            .collect(Collectors.toList());
            splitAssigner.addSplits(nonStaleSplits);
        }
    }

    @Override
    public PendingSplitsCheckpoint<FileSourceSplit> snapshotState(long checkpointId)
            throws Exception {
        final Collection<FileSourceSplit> remaining =
                maxAbsentRoundsBeforeCleanup > 0
                        ? splitAssigner.remainingSplits().stream()
                                .filter(split -> pathsAlreadyProcessed.contains(split.path()))
                                .collect(Collectors.toList())
                        : splitAssigner.remainingSplits();
        final PendingSplitsCheckpoint<FileSourceSplit> checkpoint =
                PendingSplitsCheckpoint.fromCollectionSnapshot(remaining, pathsAlreadyProcessed);

        LOG.debug("Source Checkpoint is {}", checkpoint);
        return checkpoint;
    }

    // ------------------------------------------------------------------------

    private void processDiscoveredSplits(Collection<FileSourceSplit> splits, Throwable error) {
        if (error != null) {
            LOG.error("Failed to enumerate files", error);
            return;
        }

        final boolean cleanupEnabled = maxAbsentRoundsBeforeCleanup > 0;
        final Set<Path> currentPaths = cleanupEnabled ? new HashSet<>() : null;
        final Collection<FileSourceSplit> newSplits = new ArrayList<>(splits.size());
        for (FileSourceSplit split : splits) {
            if (cleanupEnabled) {
                currentPaths.add(split.path());
            }
            if (pathsAlreadyProcessed.add(split.path())) {
                newSplits.add(split);
            }
        }

        if (cleanupEnabled) {
            cleanupAbsentPaths(currentPaths);
        }

        splitAssigner.addSplits(newSplits);

        assignSplits();
    }

    private void cleanupAbsentPaths(Set<Path> currentPaths) {
        currentPaths.forEach(absentCounters::remove);

        for (Path path : pathsAlreadyProcessed) {
            if (!currentPaths.contains(path)) {
                absentCounters.compute(path, (ignoredPath, count) -> count == null ? 1 : count + 1);
            }
        }

        // Collecting pending splits may be expensive, so defer it until cleanup is possible.
        boolean thresholdReached = false;
        for (int count : absentCounters.values()) {
            if (count >= maxAbsentRoundsBeforeCleanup) {
                thresholdReached = true;
                break;
            }
        }
        if (!thresholdReached) {
            return;
        }

        final Set<Path> pathsInAssigner =
                splitAssigner.remainingSplits().stream()
                        .map(FileSourceSplit::path)
                        .collect(Collectors.toSet());
        absentCounters
                .entrySet()
                .removeIf(
                        entry -> {
                            if (entry.getValue() >= maxAbsentRoundsBeforeCleanup
                                    && !pathsInAssigner.contains(entry.getKey())) {
                                pathsAlreadyProcessed.remove(entry.getKey());
                                LOG.debug(
                                        "Cleaned up absent path {} from pathsAlreadyProcessed",
                                        entry.getKey());
                                return true;
                            }
                            return false;
                        });
    }

    private void assignSplits() {
        final Iterator<Map.Entry<Integer, String>> awaitingReader =
                readersAwaitingSplit.entrySet().iterator();

        while (awaitingReader.hasNext()) {
            final Map.Entry<Integer, String> nextAwaiting = awaitingReader.next();

            // if the reader that requested another split has failed in the meantime, remove
            // it from the list of waiting readers
            if (!context.registeredReaders().containsKey(nextAwaiting.getKey())) {
                awaitingReader.remove();
                continue;
            }

            final String hostname = nextAwaiting.getValue();
            final int awaitingSubtask = nextAwaiting.getKey();
            final Optional<FileSourceSplit> nextSplit = splitAssigner.getNext(hostname);
            if (nextSplit.isPresent()) {
                context.assignSplit(nextSplit.get(), awaitingSubtask);
                awaitingReader.remove();
            } else {
                break;
            }
        }
    }
}
