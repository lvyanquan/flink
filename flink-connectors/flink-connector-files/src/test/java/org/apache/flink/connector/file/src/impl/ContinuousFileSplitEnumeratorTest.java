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

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.PendingSplitsCheckpoint;
import org.apache.flink.connector.file.src.assigners.SimpleSplitAssigner;
import org.apache.flink.connector.file.src.enumerate.FileEnumerator;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.connector.file.src.testutils.TestingFileEnumerator;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for the {@link ContinuousFileSplitEnumerator}. */
class ContinuousFileSplitEnumeratorTest {

    // this is no JUnit temporary folder, because we don't create actual files, we just
    // need some random file path.
    private static final File TMP_DIR = new File(System.getProperty("java.io.tmpdir"));

    private static long splitId = 1L;

    @Test
    void testDiscoverSplitWhenNoReaderRegistered() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator = createEnumerator(fileEnumerator, context);

        // make one split available and trigger the periodic discovery
        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();

        assertThat(enumerator.snapshotState(1L).getSplits()).contains(split);
    }

    @Test
    void testDiscoverWhenReaderRegistered() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator = createEnumerator(fileEnumerator, context);

        // register one reader, and let it request a split
        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        // make one split available and trigger the periodic discovery
        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();

        assertThat(enumerator.snapshotState(1L).getSplits()).isEmpty();
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits()).contains(split);
    }

    @Test
    void testRequestingReaderUnavailableWhenSplitDiscovered() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator = createEnumerator(fileEnumerator, context);

        // register one reader, and let it request a split
        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        // remove the reader (like in a failure)
        context.registeredReaders().remove(2);

        // make one split available and trigger the periodic discovery
        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();

        assertThat(context.getSplitAssignments()).doesNotContainKey(2);
        assertThat(enumerator.snapshotState(1L).getSplits()).contains(split);
    }

    @Test
    void testAbsentPathCleanedUpAfterMaxAbsentRounds() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final AtomicBoolean failScan = new AtomicBoolean();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                createEnumerator(
                        (paths, minDesiredSplits) -> {
                            if (failScan.get()) {
                                throw new IOException("test enumeration failure");
                            }
                            return fileEnumerator.enumerateSplits(paths, minDesiredSplits);
                        },
                        context,
                        2);

        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits()).containsExactly(split);
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).contains(split.path());

        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).contains(split.path());

        failScan.set(true);
        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).contains(split.path());

        failScan.set(false);
        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                .doesNotContain(split.path());
    }

    @Test
    void testPathWithPendingSplitIsNotCleanedUp() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                createEnumerator(fileEnumerator, context, 1);

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();

        for (int i = 0; i < 3; i++) {
            context.triggerAllActions();
        }

        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).contains(split.path());
        assertThat(enumerator.snapshotState(1L).getSplits()).contains(split);

        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");
        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                .doesNotContain(split.path());
    }

    @Test
    void testAbsentCounterResetWhenPathReappears() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                createEnumerator(fileEnumerator, context, 2);

        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();

        context.triggerAllActions();

        fileEnumerator.addSplits(split);
        context.triggerAllActions();
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits())
                .containsOnlyOnce(split);

        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).contains(split.path());

        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                .doesNotContain(split.path());
    }

    @Test
    void testCleanupDisabledWhenMaxAbsentRoundsIsZero() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final SimpleSplitAssigner assigner = new SimpleSplitAssigner(Collections.emptyList());
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                createEnumerator(fileEnumerator, context, assigner, 0);

        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();

        for (int i = 0; i < 5; i++) {
            context.triggerAllActions();
        }

        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).contains(split.path());

        final FileSourceSplit returnedSplit =
                createSplit(new Path(split.path().getParent(), "unknown-returned"));
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                .doesNotContain(returnedSplit.path());
        enumerator.addSplitsBack(Collections.singletonList(returnedSplit), 2);
        assertThat(enumerator.snapshotState(1L).getSplits()).containsExactly(returnedSplit);
        enumerator.handleSplitRequest(2, "localhost");
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits())
                .containsExactly(split, returnedSplit);

        final FileSourceSplit injectedSplit =
                createSplit(new Path(split.path().getParent(), "unknown-injected"));
        assigner.addSplits(Collections.singletonList(injectedSplit));
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                .doesNotContain(injectedSplit.path());
        assertThat(enumerator.snapshotState(1L).getSplits()).containsExactly(injectedSplit);
    }

    @Test
    void testSnapshotStateFiltersStaleSplitsAfterCleanup() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final SimpleSplitAssigner assigner = new SimpleSplitAssigner(Collections.emptyList());
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                createEnumerator(fileEnumerator, context, assigner, 1);

        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();

        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                .doesNotContain(split.path());

        assigner.addSplits(Collections.singletonList(split));
        assertThat(assigner.remainingSplits()).containsExactly(split);
        assertThat(enumerator.snapshotState(1L).getSplits()).doesNotContain(split);
    }

    @Test
    void testAddSplitsBackFiltersStaleSplitsAfterCleanup() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                createEnumerator(fileEnumerator, context, 1);

        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits())
                .containsOnlyOnce(split);

        context.triggerAllActions();

        enumerator.addSplitsBack(Collections.singletonList(split), 2);
        enumerator.handleSplitRequest(2, "localhost");
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits())
                .containsOnlyOnce(split);
        assertThat(enumerator.snapshotState(1L).getSplits()).doesNotContain(split);
    }

    @Test
    void testAddSplitsBackKeepsSplitsOfProcessedPaths() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                createEnumerator(fileEnumerator, context, 1);

        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();

        enumerator.addSplitsBack(Collections.singletonList(split), 2);
        assertThat(enumerator.snapshotState(1L).getSplits()).contains(split);
    }

    @Test
    void testAbsentCounterRestartsAfterCheckpointRestore() throws Exception {
        final FileSourceSplit split = createRandomSplit();
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator(split);
        final FileSource<String> source =
                FileSource.forRecordStreamFormat(new TextLineInputFormat(), split.path())
                        .setFileEnumerator(() -> fileEnumerator)
                        .setSplitAssigner(SimpleSplitAssigner::new)
                        .monitorContinuously(Duration.ofMillis(10), 2)
                        .build();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>
                enumerator = source.createEnumerator(context);
        enumerator.start();
        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits()).containsExactly(split);

        context.triggerAllActions();
        final PendingSplitsCheckpoint<FileSourceSplit> snapshot = enumerator.snapshotState(1L);
        assertThat(snapshot.getAlreadyProcessedPaths()).containsExactly(split.path());
        assertThat(snapshot.getSplits()).isEmpty();

        final SimpleVersionedSerializer<PendingSplitsCheckpoint<FileSourceSplit>> serializer =
                source.getEnumeratorCheckpointSerializer();
        assertThat(serializer.getVersion()).isEqualTo(1);
        final PendingSplitsCheckpoint<FileSourceSplit> checkpoint =
                serializer.deserialize(1, serializer.serialize(snapshot));
        final TestingSplitEnumeratorContext<FileSourceSplit> restoredContext =
                new TestingSplitEnumeratorContext<>(4);
        final SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>> restored =
                source.restoreEnumerator(restoredContext, checkpoint);
        restored.start();

        restoredContext.triggerAllActions();
        assertThat(restored.snapshotState(2L).getAlreadyProcessedPaths())
                .containsExactly(split.path());
        restoredContext.triggerAllActions();
        assertThat(restored.snapshotState(3L).getAlreadyProcessedPaths()).isEmpty();
    }

    @Test
    void testCleanedUpPathIsDiscoveredAndAssignedAgain() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                createEnumerator(fileEnumerator, context, 1);
        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits()).containsExactly(split);

        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                .doesNotContain(split.path());

        enumerator.handleSplitRequest(2, "localhost");
        final FileSourceSplit newSplit = createSplit(split.path());
        assertThat(newSplit.splitId()).isNotEqualTo(split.splitId());
        fileEnumerator.addSplits(newSplit);
        context.triggerAllActions();
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits())
                .containsExactly(split, newSplit);
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).contains(split.path());
        assertThat(enumerator.snapshotState(1L).getSplits()).isEmpty();
    }

    @Test
    void testLegacyConstructorDisablesCleanupAndKeepsUnknownReturnedSplits() throws Exception {
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator();
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final ContinuousFileSplitEnumerator enumerator =
                new ContinuousFileSplitEnumerator(
                        context,
                        fileEnumerator,
                        new SimpleSplitAssigner(Collections.emptyList()),
                        new Path[] {Path.fromLocalFile(TMP_DIR)},
                        Collections.emptySet(),
                        10L);
        enumerator.start();
        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");

        final FileSourceSplit split = createRandomSplit();
        fileEnumerator.addSplits(split);
        context.triggerAllActions();
        for (int i = 0; i < 6; i++) {
            context.triggerAllActions();
        }
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).contains(split.path());

        final FileSourceSplit returnedSplit =
                createSplit(new Path(split.path().getParent(), "unknown-returned"));
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                .doesNotContain(returnedSplit.path());
        enumerator.addSplitsBack(Collections.singletonList(returnedSplit), 2);
        assertThat(enumerator.snapshotState(1L).getSplits()).containsExactly(returnedSplit);
        enumerator.handleSplitRequest(2, "localhost");
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits())
                .containsExactly(split, returnedSplit);
    }

    @Test
    void testSourceBuilderDefaultsToFiveAbsentRounds() throws Exception {
        final FileSourceSplit split = createRandomSplit();
        final TestingFileEnumerator fileEnumerator = new TestingFileEnumerator(split);
        final FileSource<String> source =
                FileSource.forRecordStreamFormat(new TextLineInputFormat(), split.path())
                        .setFileEnumerator(() -> fileEnumerator)
                        .setSplitAssigner(SimpleSplitAssigner::new)
                        .monitorContinuously(Duration.ofMillis(10))
                        .build();
        assertThat(source.getContinuousEnumerationSettings().getMaxAbsentRoundsBeforeCleanup())
                .isEqualTo(5);
        final TestingSplitEnumeratorContext<FileSourceSplit> context =
                new TestingSplitEnumeratorContext<>(4);
        final SplitEnumerator<FileSourceSplit, PendingSplitsCheckpoint<FileSourceSplit>>
                enumerator = source.createEnumerator(context);
        enumerator.start();
        context.registerReader(2, "localhost");
        enumerator.addReader(2);
        enumerator.handleSplitRequest(2, "localhost");
        assertThat(context.getSplitAssignments().get(2).getAssignedSplits()).containsExactly(split);

        for (int i = 0; i < 4; i++) {
            context.triggerAllActions();
            assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths())
                    .containsExactly(split.path());
        }
        context.triggerAllActions();
        assertThat(enumerator.snapshotState(1L).getAlreadyProcessedPaths()).isEmpty();
    }

    @Test
    void testSourceBuilderRejectsNegativeCleanupThreshold() {
        assertThatThrownBy(
                        () ->
                                FileSource.forRecordStreamFormat(
                                                new TextLineInputFormat(),
                                                Path.fromLocalFile(TMP_DIR))
                                        .monitorContinuously(Duration.ofMillis(10), -1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxAbsentRoundsBeforeCleanup");
    }

    // ------------------------------------------------------------------------
    //  test setup helpers
    // ------------------------------------------------------------------------

    private static FileSourceSplit createRandomSplit() {
        return createSplit(Path.fromLocalFile(new File(TMP_DIR, "foo")));
    }

    private static FileSourceSplit createSplit(Path path) {
        return new FileSourceSplit(String.valueOf(splitId++), path, 0L, 0L, 0L, 0L);
    }

    private static ContinuousFileSplitEnumerator createEnumerator(
            final FileEnumerator fileEnumerator,
            final SplitEnumeratorContext<FileSourceSplit> context) {
        return createEnumerator(fileEnumerator, context, 0);
    }

    private static ContinuousFileSplitEnumerator createEnumerator(
            final FileEnumerator fileEnumerator,
            final SplitEnumeratorContext<FileSourceSplit> context,
            final int maxAbsentRoundsBeforeCleanup) {
        return createEnumerator(
                fileEnumerator,
                context,
                new SimpleSplitAssigner(Collections.emptyList()),
                maxAbsentRoundsBeforeCleanup);
    }

    private static ContinuousFileSplitEnumerator createEnumerator(
            final FileEnumerator fileEnumerator,
            final SplitEnumeratorContext<FileSourceSplit> context,
            final SimpleSplitAssigner assigner,
            final int maxAbsentRoundsBeforeCleanup) {

        final ContinuousFileSplitEnumerator enumerator =
                new ContinuousFileSplitEnumerator(
                        context,
                        fileEnumerator,
                        assigner,
                        new Path[] {Path.fromLocalFile(TMP_DIR)},
                        Collections.emptySet(),
                        10L,
                        maxAbsentRoundsBeforeCleanup);
        enumerator.start();
        return enumerator;
    }
}
