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
import static org.apache.xtable.IcebergTableAssertions.icebergTable;
import static org.apache.xtable.IcebergTableAssertions.reconstructedTimeline;
import static org.apache.xtable.MergeOnReadAssertions.assertIcebergMatchesHudi;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.config.HoodieArchivalConfig;

import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.DeleteOrphanFiles;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.spark.actions.SparkActions;

/**
 * Iceberg's own table services run on a table the format writes. Hudi owns file deletion and
 * snapshot expiry, so the format turns garbage collection off and Iceberg's snapshot expiry and
 * orphan file removal refuse to run, while the format's own expiry still runs, without another
 * reader ever seeing garbage collection on. Rewrites of manifests and position deletes are ignored,
 * and a rewrite of data files is adopted by the next Hudi write.
 */
class ITIcebergTableServicesOfIcebergWriters {
  @TempDir public static Path tempDir;

  private static SparkSession spark;

  @BeforeAll
  static void setupOnce() {
    spark = MergeOnReadAssertions.sparkSession(tempDir);
  }

  @AfterAll
  static void teardown() {
    if (spark != null) {
      spark.stop();
    }
  }

  private static Properties formatVersionThree() {
    Properties properties = MergeOnReadAssertions.deletionVectorTable(8);
    properties.setProperty(IcebergFormatConfig.FORMAT_VERSION, "3");
    return properties;
  }

  private static TestJavaHudiTable newTable(HoodieTableType tableType, Properties properties) {
    return TestJavaHudiTable.forStandardSchema(
        "services_" + UUID.randomUUID().toString().replace("-", "_"),
        tempDir,
        null,
        tableType,
        properties);
  }

  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void icebergRewritesRunBetweenHudiWrites(HoodieTableType tableType) {
    try (TestJavaHudiTable table =
        ITIcebergConcurrentWriters.create(
            tempDir,
            "services_" + UUID.randomUUID().toString().replace("-", "_"),
            tableType,
            formatVersionThree())) {
      String basePath = table.getBasePath();
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(20, true);
      table.insertRecords(20, true);
      table.upsertRecords(inserts.subList(0, 5), true);

      SparkActions.get(spark).rewriteManifests(icebergTable(basePath)).execute();
      SparkActions.get(spark).rewritePositionDeletes(icebergTable(basePath)).execute();
      table.upsertRecords(inserts.subList(5, 10), true);
      assertIcebergMatchesHudi(spark, basePath);
      assertNothingPending(reconstructedTimeline(basePath));

      long beforeRewrite = icebergTable(basePath).currentSnapshot().snapshotId();
      SparkActions.get(spark)
          .rewriteDataFiles(icebergTable(basePath))
          .option("rewrite-all", "true")
          .execute();
      assertTrue(icebergTable(basePath).currentSnapshot().snapshotId() != beforeRewrite);
      table.upsertRecords(inserts.subList(0, 2), true);
      assertIcebergMatchesHudi(spark, basePath);
      assertNothingPending(reconstructedTimeline(basePath));
    }
  }

  @Test
  void icebergExpiryAndOrphanRemovalAreRefusedWhileTheFormatsOwnExpiryRuns() {
    Properties properties = formatVersionThree();
    properties.setProperty(HoodieMetadataConfig.ENABLE.key(), "false");
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            "services_" + UUID.randomUUID().toString().replace("-", "_"),
            tempDir,
            null,
            HoodieTableType.COPY_ON_WRITE,
            HoodieArchivalConfig.newBuilder().archiveCommitsWith(2, 3).build(),
            properties)) {
      String basePath = table.getBasePath();
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(10, true);
      for (int i = 0; i < 5; i++) {
        table.upsertRecords(inserts, true);
      }
      Table icebergTable = icebergTable(basePath);
      assertEquals("false", icebergTable.properties().get(TableProperties.GC_ENABLED));
      String expiry =
          assertThrows(ValidationException.class, () -> icebergTable.expireSnapshots().commit())
              .getMessage();
      assertTrue(expiry.contains("GC is disabled"), expiry);
      assertThrows(
          ValidationException.class,
          () -> SparkActions.get(spark).expireSnapshots(icebergTable).execute());
      String orphans =
          assertThrows(
                  ValidationException.class,
                  () -> SparkActions.get(spark).deleteOrphanFiles(icebergTable).execute())
              .getMessage();
      assertTrue(orphans.contains("GC is disabled"), orphans);

      table.clean();
      table.getWriteClient().archive();
      Table afterExpiry = icebergTable(basePath);
      // Six commits and a clean, each with a snapshot of its own, of which the archiver expired
      // the oldest as it archived their instants.
      assertTrue(
          snapshotCount(afterExpiry) < 7,
          "the format's own expiry must still expire snapshots: " + snapshotCount(afterExpiry));
      assertEquals("false", afterExpiry.properties().get(TableProperties.GC_ENABLED));
      TableMetadata current = ((HasTableOperations) afterExpiry).operations().current();
      List<String> withGcOn = new ArrayList<>();
      for (TableMetadata.MetadataLogEntry entry : current.previousFiles()) {
        if (!afterExpiry.io().newInputFile(entry.file()).exists()) {
          continue;
        }
        TableMetadata version = TableMetadataParser.read(afterExpiry.io(), entry.file());
        if ("true".equals(version.properties().get(TableProperties.GC_ENABLED))) {
          withGcOn.add(entry.file());
        }
      }
      assertTrue(withGcOn.isEmpty(), "metadata versions with garbage collection on: " + withGcOn);
      table.upsertRecords(inserts.subList(0, 2), true);
      assertNothingPending(reconstructedTimeline(basePath));
    }
  }

  /**
   * A data file another writer appended is removed from the table when Hudi adopts its rows, and
   * deleted from storage once the format's expiry removes the snapshots that still hold it.
   */
  @Test
  void anAdoptedFileOfAnotherWriterIsDeletedWhenItsSnapshotsExpire() {
    Properties properties = formatVersionThree();
    properties.setProperty(HoodieMetadataConfig.ENABLE.key(), "false");
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchema(
            "services_" + UUID.randomUUID().toString().replace("-", "_"),
            tempDir,
            null,
            HoodieTableType.COPY_ON_WRITE,
            HoodieArchivalConfig.newBuilder().archiveCommitsWith(2, 3).build(),
            properties)) {
      String basePath = table.getBasePath();
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(10, true);
      ITIcebergConcurrentWriters.commitForeignAppendOfACopy(
          icebergTable(basePath), table.getAllLatestBaseFilePaths().get(0));
      Table withAppend = icebergTable(basePath);
      String appended =
          withAppend.currentSnapshot().addedDataFiles(withAppend.io()).iterator().next().location();
      table.upsertRecords(inserts, true);
      assertTrue(
          withAppend.io().newInputFile(appended).exists(),
          "the snapshot of the append still holds the file");
      for (int i = 0; i < 4; i++) {
        table.upsertRecords(inserts, true);
      }
      table.clean();
      table.getWriteClient().archive();

      assertFalse(
          withAppend.io().newInputFile(appended).exists(),
          "the adopted file must be deleted once no retained snapshot holds it: " + appended);
      table.upsertRecords(inserts.subList(0, 2), true);
      assertNothingPending(reconstructedTimeline(basePath));
    }
  }

  /**
   * Evidence for the choice to refuse Iceberg's orphan file removal: with garbage collection turned
   * on by hand and every file older than now taken for an orphan, the files it would delete from a
   * merge-on-read table holding log files, a base file without live rows, an inflight write and the
   * metadata directories. Recorded, not asserted.
   */
  @Test
  void probeWhatOrphanRemovalWouldDelete() {
    Properties properties = formatVersionThree();
    try (TestJavaHudiTable table = newTable(HoodieTableType.MERGE_ON_READ, properties)) {
      String basePath = table.getBasePath();
      List<HoodieRecord<HoodieAvroPayload>> first = table.insertRecords(10, true);
      table.insertRecords(10, true);
      table.upsertRecords(first.subList(0, 2), true);
      List<HoodieRecord<HoodieAvroPayload>> deletedWhole = table.insertRecords(5, true);
      String fullyDeletedFileGroupCommit =
          table.getMetaClient().reloadActiveTimeline().lastInstant().get().requestedTime();
      table.deleteRecords(deletedWhole, true);
      String inflight = table.startCommit();
      table.bulkInsertWithoutCommit(table.generateRecords(5), inflight);

      Table icebergTable = icebergTable(basePath);
      icebergTable.updateProperties().set(TableProperties.GC_ENABLED, "true").commit();
      DeleteOrphanFiles.Result result =
          SparkActions.get(spark)
              .deleteOrphanFiles(icebergTable(basePath))
              .olderThan(System.currentTimeMillis() + 1000)
              .deleteWith(path -> {})
              .execute();
      List<String> orphans =
          StreamSupport.stream(result.orphanFileLocations().spliterator(), false)
              .map(path -> path.substring(path.lastIndexOf('/') + 1))
              .sorted()
              .collect(Collectors.toList());
      System.out.printf(
          "[T3.3-PROBE] orphan file removal would delete %s; inflight write %s, file group whose"
              + " rows were all deleted written by %s%n",
          orphans, inflight, fullyDeletedFileGroupCommit);
      assertFalse(
          orphans.stream().anyMatch(path -> path.contains("/.hoodie/")), orphans.toString());
    }
  }

  private static int snapshotCount(Table table) {
    int count = 0;
    for (Snapshot ignored : table.snapshots()) {
      count++;
    }
    return count;
  }

  private static String messages(Throwable thrown) {
    StringBuilder messages = new StringBuilder();
    for (Throwable t = thrown; t != null; t = t.getCause() == t ? null : t.getCause()) {
      messages.append(t.getMessage()).append(" | ");
    }
    return messages.toString();
  }
}
