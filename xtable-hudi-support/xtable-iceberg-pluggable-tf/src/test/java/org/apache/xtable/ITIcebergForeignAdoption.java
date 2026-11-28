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

import static org.apache.xtable.ITIcebergConcurrentWriters.commitForeignAppendOfACopy;
import static org.apache.xtable.ITIcebergConcurrentWriters.commitForeignDelete;
import static org.apache.xtable.ITIcebergConcurrentWriters.onlyBaseFile;
import static org.apache.xtable.ITIcebergConcurrentWriters.recordKeys;
import static org.apache.xtable.ITIcebergConcurrentWriters.rowCount;
import static org.apache.xtable.IcebergTableAssertions.assertNothingPending;
import static org.apache.xtable.IcebergTableAssertions.icebergTable;
import static org.apache.xtable.IcebergTableAssertions.reconstructedTimeline;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.timeline.HoodieTimeline;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;

import org.apache.xtable.timeline.IcebergForeignSnapshots;

/**
 * On a table that adopts the changes of other Iceberg writers, a Hudi write first adopts the
 * snapshots they committed, as a commit of its own that reads the appended files and the deleted
 * positions on the write client's executors, and a commit of another writer that lands during a
 * Hudi write does not block it unless they conflict.
 */
class ITIcebergForeignAdoption {
  @TempDir public static Path tempDir;

  private static final int ROWS = 10;

  private static Properties adopting() {
    Properties settings = new Properties();
    settings.setProperty(
        HoodieTableConfig.TABLE_FORMAT.key(), IcebergTableFormatWithInterleavedCommits.NAME);
    settings.setProperty(IcebergFormatConfig.FORMAT_VERSION, "3");
    settings.setProperty(IcebergForeignWrites.MODE, "adopt");
    settings.setProperty(HudiPositionalDeleteExtractor.UPDATES_AS_DELETES_AND_INSERTS, "true");
    settings.setProperty("hoodie.index.type", "SIMPLE");
    settings.setProperty("hoodie.parquet.small.file.limit", "0");
    return settings;
  }

  private static TestJavaHudiTable newTable(HoodieTableType tableType) {
    return ITIcebergConcurrentWriters.create(
        tempDir,
        "adoption_" + UUID.randomUUID().toString().replace("-", "_"),
        tableType,
        adopting());
  }

  /**
   * An append of another writer lands while a Hudi write publishes, and both commit. The append
   * holds a copy of the Hudi rows, so every key collides; the next Hudi write adopts it, after
   * which Iceberg readers see each key once more and Hudi has adopted the snapshot.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void anAppendThatLandsDuringAHudiWriteIsAdoptedByTheNextWrite(HoodieTableType tableType) {
    try (TestJavaHudiTable table = newTable(tableType)) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      String baseFile = onlyBaseFile(table);
      String basePath = table.getBasePath();
      long[] foreign = new long[1];
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () -> foreign[0] = commitForeignAppendOfACopy(icebergTable(basePath), baseFile));
      table.insertRecords(ROWS, true);
      assertEquals(foreign[0], icebergTable(basePath).currentSnapshot().parentId().longValue());
      assertEquals(3L * ROWS, rowCount(icebergTable(basePath)));

      table.upsertRecords(inserts.subList(0, 1), true);

      assertEquals(2L * ROWS, rowCount(icebergTable(basePath)), "the copied keys are adopted");
      assertAdopted(icebergTable(basePath), foreign[0]);
      assertNothingPending(reconstructedTimeline(basePath));
      if (tableType == HoodieTableType.COPY_ON_WRITE) {
        assertEquals(2 * ROWS, hudiKeys(table).size());
      }
    }
  }

  /**
   * Another writer's update of a Hudi row, a deletion vector on the old row and an append of the
   * new one with the same key, is adopted as an update: the appended row wins over the delete.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void aForeignUpdateIsAdoptedAsAnUpdate(HoodieTableType tableType) {
    try (TestJavaHudiTable table = newTable(tableType)) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      String baseFile = onlyBaseFile(table);
      String basePath = table.getBasePath();
      commitForeignDelete(icebergTable(basePath), baseFile, null, 0, 1);
      long foreignAppend = commitForeignAppendOfACopy(icebergTable(basePath), baseFile);
      assertEquals(2L * ROWS - 2, rowCount(icebergTable(basePath)));

      table.upsertRecords(inserts.subList(5, 6), true);

      assertEquals(ROWS, rowCount(icebergTable(basePath)), "the deleted keys come back updated");
      if (tableType == HoodieTableType.COPY_ON_WRITE) {
        assertEquals(ROWS, hudiKeys(table).size());
      }
      assertAdopted(icebergTable(basePath), foreignAppend);
    }
  }

  /**
   * The writer dies after Hudi completed the adoption commit and before its Iceberg commit. The
   * adoption is pending and the foreign snapshot stays unadopted; once the adoption is rolled back,
   * the next write adopts the snapshot again, exactly once.
   */
  @Test
  void anAdoptionThatDiesBeforeItsIcebergCommitIsAdoptedAgainOnce() {
    try (TestJavaHudiTable table = newTable(HoodieTableType.COPY_ON_WRITE)) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      String baseFile = onlyBaseFile(table);
      String basePath = table.getBasePath();
      long foreign = commitForeignDelete(icebergTable(basePath), baseFile, null, 0);
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () -> {
            throw new IllegalStateException("the writer dies");
          });
      assertThrows(Throwable.class, () -> table.upsertRecords(inserts.subList(5, 6), true));
      HoodieTimeline timeline = reconstructedTimeline(basePath);
      String adoption = timeline.filterInflightsAndRequested().lastInstant().get().requestedTime();
      assertEquals(ROWS - 1, rowCount(icebergTable(basePath)));

      table.rollback(adoption);
      table.upsertRecords(inserts.subList(5, 6), true);

      assertEquals(ROWS - 1, rowCount(icebergTable(basePath)));
      assertEquals(ROWS - 1, hudiKeys(table).size());
      assertAdopted(icebergTable(basePath), foreign);
      int adoptions = 0;
      for (Snapshot snapshot : icebergTable(basePath).snapshots()) {
        String adopted = snapshot.summary().get(IcebergForeignSnapshots.ADOPTED_SNAPSHOTS);
        if (adopted != null
            && IcebergForeignSnapshots.parseAdoptedSnapshots(adopted).containsKey(foreign)) {
          adoptions++;
        }
      }
      assertEquals(1, adoptions, "the foreign snapshot must be adopted exactly once");
    }
  }

  /** Scheduling a clustering adopts first, so the plan rewrites the file groups without the row. */
  @Test
  void aClusteringAdoptsBeforeItIsPlanned() {
    try (TestJavaHudiTable table = newTable(HoodieTableType.MERGE_ON_READ)) {
      table.insertRecords(ROWS, true);
      String baseFile = onlyBaseFile(table);
      String basePath = table.getBasePath();
      long foreign = commitForeignDelete(icebergTable(basePath), baseFile, null, 3);

      table.cluster();

      assertEquals(ROWS - 1, rowCount(icebergTable(basePath)));
      assertEquals(ROWS - 1, hudiKeys(table).size());
      assertAdopted(icebergTable(basePath), foreign);
      assertNothingPending(reconstructedTimeline(basePath));
    }
  }

  /**
   * A delete of another writer lands while the adoption commit of a Hudi write retries its Iceberg
   * commit, on a file group the adoption does not touch, so the adoption commits. The write was
   * computed from the adoption's plan, before that delete, so its publish fails as a conflict when
   * it rewrites that file group; the next write adopts the delete.
   */
  @Test
  void aDeleteThatLandsWhileAnAdoptionCommitsFailsTheWriteThatRewritesItsFile() {
    String tableName = "adoption_" + UUID.randomUUID().toString().replace("-", "_");
    Properties settings = ITIcebergConcurrentWriters.settings(true, tableName);
    settings.putAll(adopting());
    try (TestJavaHudiTable table =
        ITIcebergConcurrentWriters.create(
            tempDir, tableName, HoodieTableType.COPY_ON_WRITE, settings)) {
      Supplier<Table> iceberg =
          ITIcebergConcurrentWriters.icebergTableSupplier(settings, tableName, table.getBasePath());
      List<HoodieRecord<HoodieAvroPayload>> first = table.insertRecords(ROWS, true);
      String fileF = onlyBaseFile(table);
      List<HoodieRecord<HoodieAvroPayload>> second = table.insertRecords(ROWS, true);
      String fileG =
          table.getAllLatestBaseFilePaths().stream()
              .filter(p -> !p.equals(fileF))
              .findFirst()
              .get();
      long deleteOnF = commitForeignDelete(iceberg.get(), fileF, null, 0);
      long[] deleteOnG = new long[1];
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () ->
              InterleavingInMemoryCatalog.BEFORE_NEXT_COMMIT.put(
                  tableName,
                  () -> deleteOnG[0] = commitForeignDelete(iceberg.get(), fileG, null, 0)));
      String gKey = recordKeys(table.getMetaClient(), fileG).get(5);
      List<HoodieRecord<HoodieAvroPayload>> rewriteG =
          second.stream()
              .filter(record -> record.getRecordKey().equals(gKey))
              .collect(java.util.stream.Collectors.toList());

      Throwable failure = assertThrows(Throwable.class, () -> table.upsertRecords(rewriteG, true));

      assertTrue(
          ITIcebergConcurrentWriters.hasCause(
              failure, org.apache.hudi.exception.HoodieWriteConflictException.class),
          failure.toString());
      assertAdopted(iceberg.get(), deleteOnF);
      assertTrue(deleteOnG[0] != 0);
      assertEquals(2L * ROWS - 2, rowCount(iceberg.get()));

      table.upsertRecords(first.subList(5, 6), true);
      assertAdopted(iceberg.get(), deleteOnG[0]);
      assertEquals(2L * ROWS - 2, rowCount(iceberg.get()));
      assertEquals(2 * ROWS - 2, hudiKeys(table).size());
    }
  }

  private static void assertAdopted(Table icebergTable, long foreignSnapshotId) {
    boolean adopted = false;
    for (Snapshot snapshot : icebergTable.snapshots()) {
      String value = snapshot.summary().get(IcebergForeignSnapshots.ADOPTED_SNAPSHOTS);
      adopted |=
          value != null
              && IcebergForeignSnapshots.parseAdoptedSnapshots(value)
                  .containsKey(foreignSnapshotId);
    }
    assertTrue(adopted, "foreign snapshot " + foreignSnapshotId + " was not adopted");
  }

  /** The keys of the latest base files, which are Hudi's rows on a table without log files. */
  private static Set<String> hudiKeys(TestJavaHudiTable table) {
    table.getMetaClient().reloadActiveTimeline();
    Set<String> keys = new HashSet<>();
    for (String baseFile : table.getAllLatestBaseFilePaths()) {
      keys.addAll(recordKeys(table.getMetaClient(), baseFile));
    }
    return keys;
  }
}
