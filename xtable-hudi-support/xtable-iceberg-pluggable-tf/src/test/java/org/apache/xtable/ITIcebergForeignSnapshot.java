/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
 
package org.apache.xtable;

import static org.apache.xtable.IcebergTableAssertions.assertNothingPending;
import static org.apache.xtable.IcebergTableAssertions.completedCommitTimes;
import static org.apache.xtable.IcebergTableAssertions.icebergRowCount;
import static org.apache.xtable.IcebergTableAssertions.icebergTable;
import static org.apache.xtable.IcebergTableAssertions.reconstructedTimeline;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.config.HoodieArchivalConfig;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;

import org.apache.xtable.timeline.IcebergSnapshotInstants;

/**
 * A snapshot committed through the Iceberg API by another writer (for example an external
 * maintenance job) has no XTable metadata in its summary and records no Hudi instant. Loading the
 * timeline, writing and archiving tolerate one that changes no data or delete files. One that does
 * refuses Hudi writes, before they touch data, until the Iceberg table is rolled back to its
 * parent.
 */
class ITIcebergForeignSnapshot {
  @TempDir public static Path tempDir;

  @Test
  void timelineLoadToleratesSnapshotsWithoutXTableMetadata() {
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            "foreign_snapshot_" + UUID.randomUUID().toString().replace("-", "_"),
            tempDir,
            null,
            HoodieTableType.COPY_ON_WRITE)) {
      String commitInstant = table.startCommit();
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.generateRecords(20);
      table.insertRecordsWithCommitAlreadyStarted(inserts, commitInstant, true);

      long foreignSnapshotId = commitForeignSnapshot(table.getBasePath());

      // Reloading the timeline reads every Iceberg snapshot; it must not fail on the foreign one
      // and must still surface the instant that the plugin committed, once.
      List<HoodieInstant> completed =
          table.getMetaClient().reloadActiveTimeline().filterCompletedInstants().getInstants();
      assertEquals(
          1,
          completed.stream().filter(i -> i.requestedTime().equals(commitInstant)).count(),
          "the plugin instant must stay visible once after a foreign snapshot is added");
      assertTrue(
          table.getMetaClient().getActiveTimeline().filterInflightsAndRequested().empty(),
          "a foreign snapshot must not make any instant pending");

      // The table stays writable, and the next snapshot builds on the foreign one.
      table.upsertRecords(inserts.subList(0, 5), true);
      Snapshot current = icebergTable(table.getBasePath()).currentSnapshot();
      assertEquals(foreignSnapshotId, current.parentId().longValue());
      assertTrue(IcebergSnapshotInstants.recordsInstant(current));
    }
  }

  @Test
  void archivalExpiresAForeignSnapshotOnlyWithTheArchivedInstantsAroundIt() {
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            "foreign_archival_" + UUID.randomUUID().toString().replace("-", "_"),
            tempDir,
            null,
            HoodieTableType.COPY_ON_WRITE,
            HoodieArchivalConfig.newBuilder().archiveCommitsWith(2, 3).build(),
            withoutMetadataTable())) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(10, true);
      long insertSnapshotId = icebergTable(table.getBasePath()).currentSnapshot().snapshotId();
      long foreignSnapshotId = commitForeignSnapshot(table.getBasePath());
      table.upsertRecords(inserts, true);
      long firstSnapshotAfterForeign =
          icebergTable(table.getBasePath()).currentSnapshot().snapshotId();
      for (int i = 0; i < 4; i++) {
        table.upsertRecords(inserts, true);
      }
      table.clean();
      table.getWriteClient().archive();

      Table icebergTable = icebergTable(table.getBasePath());
      Set<String> activeInstantKeys =
          table
              .getMetaClient()
              .reloadActiveTimeline()
              .getInstantsAsStream()
              .map(i -> i.requestedTime() + "." + i.getAction())
              .collect(Collectors.toSet());
      List<Snapshot> retained = IcebergSnapshotInstants.ancestorsOldestFirst(icebergTable);
      assertTrue(
          retained.stream().noneMatch(snapshot -> snapshot.snapshotId() == insertSnapshotId),
          "archival did not expire the snapshot of the first commit");
      for (Snapshot snapshot : retained) {
        if (!IcebergSnapshotInstants.recordsInstant(snapshot)) {
          continue;
        }
        HoodieInstant instant =
            IcebergSnapshotInstants.recordedInstant(
                snapshot, table.getMetaClient().getInstantGenerator());
        assertTrue(
            activeInstantKeys.contains(instant.requestedTime() + "." + instant.getAction()),
            "a retained snapshot records an instant Hudi has archived: " + instant);
      }
      Set<Long> retainedIds =
          retained.stream().map(Snapshot::snapshotId).collect(Collectors.toSet());
      assertEquals(
          retainedIds.contains(firstSnapshotAfterForeign),
          retainedIds.contains(foreignSnapshotId),
          "the foreign snapshot is expired exactly when the snapshot after it is");
      // The timeline still loads after archival and the table stays writable.
      table.upsertRecords(inserts.subList(0, 2), true);
      assertTrue(
          table.getMetaClient().reloadActiveTimeline().filterInflightsAndRequested().empty());
    }
  }

  @Test
  void aForeignSnapshotThatChangesDataRefusesWritesUntilTheTableIsRolledBack() {
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            "foreign_refused_" + UUID.randomUUID().toString().replace("-", "_"),
            tempDir,
            null,
            HoodieTableType.COPY_ON_WRITE)) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(10, true);
      long hudiSnapshotId = icebergTable(table.getBasePath()).currentSnapshot().snapshotId();
      List<String> completedBefore =
          completedCommitTimes(reconstructedTimeline(table.getBasePath()));
      long foreignSnapshotId = commitForeignFileDelete(table.getBasePath());

      // Reads go on: the timeline loads with the same completed commits and nothing pending.
      assertEquals(
          completedBefore, completedCommitTimes(reconstructedTimeline(table.getBasePath())));
      assertNothingPending(reconstructedTimeline(table.getBasePath()));

      String message =
          refusalMessage(
              assertThrows(
                  Exception.class, () -> table.upsertRecords(inserts.subList(0, 2), true)));
      assertTrue(message.contains("Iceberg snapshot " + foreignSnapshotId), message);
      assertTrue(message.contains("removes 1 data file (operation delete)"), message);
      assertTrue(message.contains("rollbackTo(" + hudiSnapshotId + ")"), message);
      // The refused write left no instant and no snapshot behind.
      assertNothingPending(reconstructedTimeline(table.getBasePath()));
      assertEquals(
          completedBefore, completedCommitTimes(reconstructedTimeline(table.getBasePath())));
      assertEquals(
          foreignSnapshotId, icebergTable(table.getBasePath()).currentSnapshot().snapshotId());

      icebergTable(table.getBasePath()).manageSnapshots().rollbackTo(hudiSnapshotId).commit();
      table.upsertRecords(inserts.subList(0, 2), true);
      Snapshot current = icebergTable(table.getBasePath()).currentSnapshot();
      assertEquals(hudiSnapshotId, current.parentId().longValue());
      assertTrue(IcebergSnapshotInstants.recordsInstant(current));
      assertEquals(10, icebergRowCount(table.getBasePath()));
      assertNothingPending(reconstructedTimeline(table.getBasePath()));
    }
  }

  /**
   * A foreign snapshot committed after a Hudi write started is refused at the write's next instant
   * transition, at the latest when it completes, so the write is never published on top of it. It
   * stays pending until the Iceberg table is rolled back, and is then rolled back in Hudi.
   */
  @Test
  void aForeignSnapshotCommittedDuringAWriteIsRefusedBeforeTheWriteIsPublished() {
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            "foreign_inflight_" + UUID.randomUUID().toString().replace("-", "_"),
            tempDir,
            null,
            HoodieTableType.COPY_ON_WRITE)) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(10, true);
      long hudiSnapshotId = icebergTable(table.getBasePath()).currentSnapshot().snapshotId();
      String commitInstant = table.startCommit();
      long foreignSnapshotId = commitForeignFileDelete(table.getBasePath());
      List<HoodieRecord<HoodieAvroPayload>> more = table.generateRecords(5);
      String message =
          refusalMessage(
              assertThrows(
                  Exception.class,
                  () -> table.insertRecordsWithCommitAlreadyStarted(more, commitInstant, true)));
      assertTrue(message.contains("Iceberg snapshot " + foreignSnapshotId), message);
      assertEquals(
          foreignSnapshotId, icebergTable(table.getBasePath()).currentSnapshot().snapshotId());
      assertTrue(
          !completedCommitTimes(reconstructedTimeline(table.getBasePath())).contains(commitInstant),
          "the refused write must not complete");

      icebergTable(table.getBasePath()).manageSnapshots().rollbackTo(hudiSnapshotId).commit();
      // The helper writes under optimistic concurrency, whose lazy failed-writes policy rolls a
      // failed write back only once its heartbeat expires, so it is rolled back here directly.
      table.rollback(commitInstant);
      table.upsertRecords(inserts.subList(0, 2), true);
      assertNothingPending(reconstructedTimeline(table.getBasePath()));
      assertTrue(
          !completedCommitTimes(reconstructedTimeline(table.getBasePath()))
              .contains(commitInstant));
      assertEquals(10, icebergRowCount(table.getBasePath()));
    }
  }

  /** The refusal, wherever Hudi wrapped it. */
  private static String refusalMessage(Throwable thrown) {
    for (Throwable t = thrown; t != null; t = t.getCause() == t ? null : t.getCause()) {
      if (t.getMessage() != null && t.getMessage().contains("was committed by a writer other")) {
        System.out.printf(
            "[FOREIGN-IT] refused at %s: %s%n",
            Arrays.stream(t.getStackTrace())
                .limit(4)
                .map(StackTraceElement::toString)
                .collect(Collectors.joining(" < ")),
            t.getMessage());
        return t.getMessage();
      }
    }
    throw new AssertionError("the write failed without the foreign-snapshot refusal", thrown);
  }

  /** Removes one of the table's data files through the Iceberg API, as another writer could. */
  private static long commitForeignFileDelete(String basePath) {
    Table icebergTable = icebergTable(basePath);
    DataFile file =
        icebergTable.currentSnapshot().addedDataFiles(icebergTable.io()).iterator().next();
    icebergTable.newDelete().deleteFile(file).commit();
    icebergTable.refresh();
    Snapshot foreign = icebergTable.currentSnapshot();
    assertTrue(!IcebergSnapshotInstants.recordsInstant(foreign));
    return foreign.snapshotId();
  }

  /** Hudi bounds archival by the metadata table's compaction, so it runs without one here. */
  private static Properties withoutMetadataTable() {
    Properties properties = new Properties();
    properties.setProperty(HoodieMetadataConfig.ENABLE.key(), "false");
    return properties;
  }

  /** An empty append through the Iceberg API, as another writer or a maintenance job commits. */
  private static long commitForeignSnapshot(String basePath) {
    Table icebergTable = icebergTable(basePath);
    icebergTable.newFastAppend().set("external-writer", "true").commit();
    icebergTable.refresh();
    Snapshot foreign = icebergTable.currentSnapshot();
    assertTrue(!IcebergSnapshotInstants.recordsInstant(foreign));
    return foreign.snapshotId();
  }
}
