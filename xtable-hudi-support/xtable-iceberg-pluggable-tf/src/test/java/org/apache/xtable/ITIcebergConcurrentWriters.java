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

import static org.apache.xtable.IcebergTableAssertions.icebergTable;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import lombok.SneakyThrows;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.hudi.avro.model.HoodieInstantInfo;
import org.apache.hudi.avro.model.HoodieRollbackPlan;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieWriteConflictException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.storage.StoragePath;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.OutputFileFactory;

import org.apache.xtable.iceberg.IcebergCatalogConfig;
import org.apache.xtable.iceberg.IcebergTableManager;

/**
 * A Hudi write and a merge-on-read DELETE through another Iceberg writer race on a data file the
 * Hudi write rewrites: a copy-on-write upsert of another row of the file, or a clustering of a
 * merge-on-read table. Exactly one of the two commits, and no delete is lost: Iceberg readers never
 * see the deleted row again.
 *
 * <p>The foreign delete lands either after Hudi completed the instant and before the format stages
 * its Iceberg commit, or after staging, while Iceberg's transaction commits and has to retry. In
 * the other order, the Hudi commit lands first and the foreign delete, validated as Iceberg's Spark
 * writer validates a merge-on-read delete, fails.
 */
class ITIcebergConcurrentWriters {
  @TempDir public static Path tempDir;

  /** When the foreign delete lands, relative to the Hudi write that rewrites its data file. */
  enum Race {
    /** After Hudi completed the instant, before the format stages its Iceberg commit. */
    FOREIGN_BEFORE_STAGING,
    /** After the format staged its Iceberg commit, so Iceberg's transaction retries. */
    FOREIGN_DURING_ICEBERG_RETRY,
    /** After the Hudi commit, from a scan of the snapshot before it. */
    HUDI_FIRST
  }

  private static final int ROWS = 10;

  static Stream<Arguments> tableTypesAndRaces() {
    List<Arguments> arguments = new ArrayList<>();
    for (HoodieTableType tableType : HoodieTableType.values()) {
      for (Race race : Race.values()) {
        arguments.add(Arguments.of(tableType, race));
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("tableTypesAndRaces")
  void aForeignDeleteRacingAHudiRewriteOfItsFileIsNeverLost(HoodieTableType tableType, Race race) {
    String tableName = "concurrent_" + UUID.randomUUID().toString().replace("-", "_");
    Properties settings = settings(race == Race.FOREIGN_DURING_ICEBERG_RETRY, tableName);
    try (TestJavaHudiTable table = create(tableName, tableType, settings)) {
      Supplier<Table> iceberg = icebergTableSupplier(settings, tableName, table.getBasePath());
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      String baseFile = onlyBaseFile(table);
      List<String> keys = recordKeys(table.getMetaClient(), baseFile);
      assertEquals(ROWS, keys.size());
      HoodieRecord<HoodieAvroPayload> updated =
          inserts.stream()
              .filter(record -> record.getRecordKey().equals(keys.get(ROWS - 1)))
              .findFirst()
              .get();
      Runnable hudiRewrite =
          tableType == HoodieTableType.COPY_ON_WRITE
              ? () -> table.upsertRecords(Collections.singletonList(updated), true)
              : table::cluster;
      long beforeHudi = iceberg.get().currentSnapshot().snapshotId();

      if (race == Race.HUDI_FIRST) {
        hudiRewrite.run();
        Table afterHudi = iceberg.get();
        assertTrue(
            removedDataFileNames(afterHudi, afterHudi.currentSnapshot())
                .contains(new StoragePath(baseFile).getName()),
            "the Hudi write must rewrite the data file the foreign delete targets");
        assertThrows(
            ValidationException.class,
            () -> commitForeignDelete(iceberg.get(), baseFile, beforeHudi, 0));
        assertEquals(ROWS, rowCount(iceberg.get()));
        return;
      }

      long[] foreignSnapshot = new long[1];
      Runnable foreignDelete =
          () -> foreignSnapshot[0] = commitForeignDelete(iceberg.get(), baseFile, null, 0);
      String basePath = table.getMetaClient().getBasePath().toString();
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          basePath,
          race == Race.FOREIGN_BEFORE_STAGING
              ? foreignDelete
              : () -> InterleavingInMemoryCatalog.BEFORE_NEXT_COMMIT.put(tableName, foreignDelete));
      Throwable failure = null;
      try {
        hudiRewrite.run();
      } catch (Throwable thrown) {
        failure = thrown;
      }

      assertTrue(foreignSnapshot[0] != 0, "the foreign delete must have been committed");
      assertEquals(
          ROWS - 1,
          rowCount(iceberg.get()),
          "the Hudi write must not bring back the row the foreign writer deleted");
      assertEquals(foreignSnapshot[0], iceberg.get().currentSnapshot().snapshotId());
      assertTrue(
          hasCause(failure, HoodieWriteConflictException.class),
          "the Hudi write must fail as a write conflict, so that it can be retried: " + failure);
    }
  }

  /**
   * An append by another Iceberg writer lands while a Hudi upsert of other data files publishes.
   * Neither conflicts with the other, so both commit, Hudi's on top of the append. On a table that
   * refuses the changes of other writers, the next Hudi write is refused until the append is rolled
   * back; ITIcebergForeignAdoption covers the adoption.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("tableTypes")
  void aForeignAppendRacingAHudiWriteOfOtherFilesCommitsBoth(HoodieTableType tableType) {
    String tableName = "concurrent_" + UUID.randomUUID().toString().replace("-", "_");
    Properties settings = settings(false, tableName);
    settings.putAll(ITIcebergForeignSnapshot.refusingForeignWrites());
    try (TestJavaHudiTable table = create(tableName, tableType, settings)) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      String baseFile = onlyBaseFile(table);
      Supplier<Table> iceberg = () -> icebergTable(table.getBasePath());
      long[] foreignSnapshot = new long[1];
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () -> foreignSnapshot[0] = commitForeignAppendOfACopy(iceberg.get(), baseFile));

      table.upsertRecords(inserts.subList(0, 2), true);

      Table afterHudi = iceberg.get();
      assertTrue(foreignSnapshot[0] != 0);
      assertEquals(foreignSnapshot[0], afterHudi.currentSnapshot().parentId().longValue());
      assertEquals(2L * ROWS, rowCount(afterHudi), "both the Hudi rows and the appended copy");
      Throwable refused =
          assertThrows(Throwable.class, () -> table.upsertRecords(inserts.subList(0, 2), true));
      assertTrue(
          causeMessages(refused).contains("Iceberg snapshot " + foreignSnapshot[0]),
          causeMessages(refused));
    }
  }

  /**
   * The writer dies after Hudi completed the instant and before the Iceberg commit. The instant is
   * pending, since no snapshot records it, and its rollback leaves Iceberg as it was.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("tableTypes")
  void aWriterThatDiesBeforeTheIcebergCommitLeavesTheInstantPending(HoodieTableType tableType) {
    String tableName = "concurrent_" + UUID.randomUUID().toString().replace("-", "_");
    try (TestJavaHudiTable table = create(tableName, tableType, settings(false, tableName))) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      Table before = icebergTable(table.getBasePath());
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () -> {
            throw new IllegalStateException("the writer dies");
          });
      String instant = table.startCommit();
      assertThrows(
          Throwable.class,
          () -> table.upsertRecordsWithCommitAlreadyStarted(inserts.subList(0, 2), instant, true));

      HoodieTimeline timeline = IcebergTableAssertions.reconstructedTimeline(table.getBasePath());
      assertTrue(
          timeline.filterInflightsAndRequested().containsInstant(instant),
          "the instant must be pending: " + timeline.getInstants());
      assertEquals(
          before.currentSnapshot().snapshotId(),
          icebergTable(table.getBasePath()).currentSnapshot().snapshotId());

      // The helper writes under the lazy failed-writes policy, whose rollback waits for the
      // heartbeat to expire, so the failed write is rolled back here directly.
      table.rollback(instant);
      table.upsertRecords(inserts.subList(0, 2), true);
      IcebergTableAssertions.assertNothingPending(
          IcebergTableAssertions.reconstructedTimeline(table.getBasePath()));
      assertEquals(ROWS, rowCount(icebergTable(table.getBasePath())));
    }
  }

  /**
   * The catalog commit lands but its outcome is reported unknown. The Hudi write fails without a
   * conflict, so it is not retried, and the next load of the timeline finds the instant completed
   * from the snapshot; the deletion vectors the commit wrote are kept.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("tableTypes")
  void aCatalogCommitWithAnUnknownOutcomeIsResolvedFromTheTable(HoodieTableType tableType) {
    String tableName = "concurrent_" + UUID.randomUUID().toString().replace("-", "_");
    Properties settings = settings(true, tableName);
    try (TestJavaHudiTable table = create(tableName, tableType, settings)) {
      Supplier<Table> iceberg = icebergTableSupplier(settings, tableName, table.getBasePath());
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () ->
              InterleavingInMemoryCatalog.AFTER_NEXT_COMMIT.put(
                  tableName,
                  () -> {
                    throw new CommitStateUnknownException(
                        new RuntimeException("the catalog did not answer"));
                  }));
      String instant = table.startCommit();
      Throwable failure =
          assertThrows(
              Throwable.class,
              () ->
                  table.upsertRecordsWithCommitAlreadyStarted(
                      inserts.subList(0, 2), instant, true));
      assertTrue(hasCause(failure, CommitStateUnknownException.class), failure.toString());
      assertTrue(
          !hasCause(failure, HoodieWriteConflictException.class),
          "an unknown outcome must not be retried as a conflict: " + failure);

      HoodieTimeline timeline = table.getMetaClient().reloadActiveTimeline();
      assertTrue(
          timeline.filterCompletedInstants().containsInstant(instant),
          "the snapshot records the instant, so it is completed: " + timeline.getInstants());
      Table afterCommit = iceberg.get();
      assertEquals(ROWS, rowCount(afterCommit));
      try (CloseableIterable<FileScanTask> tasks = afterCommit.newScan().planFiles()) {
        for (FileScanTask task : tasks) {
          for (DeleteFile deleteFile : task.deletes()) {
            assertTrue(
                afterCommit.io().newInputFile(deleteFile.location()).exists(),
                "a deletion vector of the landed commit was deleted: " + deleteFile.location());
          }
        }
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      table.upsertRecords(inserts.subList(2, 4), true);
      assertEquals(ROWS, rowCount(iceberg.get()));
    }
  }

  /**
   * Two Hudi writers under optimistic concurrency control and another Iceberg writer. Writer B
   * commits to a file group of its own while writer A rewrites another; then the foreign delete on
   * writer A's file lands while A publishes. Hudi's conflict resolution lets both Hudi writes
   * through, the publish skips writer B's snapshot as one Hudi already judged, and A fails on the
   * foreign delete.
   */
  @Test
  void twoHudiWritersAndAForeignDelete() {
    String tableName = "concurrent_" + UUID.randomUUID().toString().replace("-", "_");
    Properties settings = settings(false, tableName);
    settings.setProperty("hoodie.parquet.small.file.limit", "0");
    try (TestJavaHudiTable writerA = create(tableName, HoodieTableType.COPY_ON_WRITE, settings)) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = writerA.insertRecords(ROWS, true);
      String baseFileOfA = onlyBaseFile(writerA);
      String basePath = writerA.getBasePath();
      try (TestJavaHudiTable writerB =
          TestJavaHudiTable.forStandardSchemaAtBasePath(
              tableName, basePath, null, HoodieTableType.COPY_ON_WRITE, settings)) {
        String instantOfA = writerA.startCommit();
        List<HoodieRecord<HoodieAvroPayload>> updates = inserts.subList(0, 2);
        writerB.insertRecords(ROWS, true);
        long snapshotOfB = icebergTable(basePath).currentSnapshot().snapshotId();

        long[] foreignSnapshot = new long[1];
        IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
            writerA.getMetaClient().getBasePath().toString(),
            () ->
                foreignSnapshot[0] =
                    commitForeignDelete(icebergTable(basePath), baseFileOfA, null, 3));
        Throwable failure =
            assertThrows(
                Throwable.class,
                () -> writerA.upsertRecordsWithCommitAlreadyStarted(updates, instantOfA, true));

        assertTrue(hasCause(failure, HoodieWriteConflictException.class), failure.toString());
        Table after = icebergTable(basePath);
        assertEquals(foreignSnapshot[0], after.currentSnapshot().snapshotId());
        assertEquals(snapshotOfB, after.currentSnapshot().parentId().longValue());
        assertEquals(2L * ROWS - 1, rowCount(after));
      }
    }
  }

  /**
   * A writer that loaded the timeline while another writer's instant was completed in Hudi but not
   * yet published sees that instant pending. Once the publish lands, a rollback the stale writer
   * plans for it is refused, before any plan is written.
   */
  @Test
  void aRollbackOfAnInstantPublishedSinceTheTimelineLoadedIsRefused() {
    String tableName = "concurrent_" + UUID.randomUUID().toString().replace("-", "_");
    try (TestJavaHudiTable table =
        create(tableName, HoodieTableType.COPY_ON_WRITE, settings(false, tableName))) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      HoodieActiveTimeline[] stale = new HoodieActiveTimeline[1];
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () -> stale[0] = HoodieTableMetaClient.reload(table.getMetaClient()).getActiveTimeline());
      String instant = table.startCommit();
      table.upsertRecordsWithCommitAlreadyStarted(inserts.subList(0, 2), instant, true);
      assertTrue(
          stale[0].filterInflightsAndRequested().containsInstant(instant),
          "the stale timeline must see the instant pending: " + stale[0].getInstants());

      HoodieRollbackPlan plan =
          HoodieRollbackPlan.newBuilder()
              .setInstantToRollback(
                  HoodieInstantInfo.newBuilder()
                      .setCommitTime(instant)
                      .setAction(HoodieTimeline.COMMIT_ACTION)
                      .build())
              .setRollbackRequests(Collections.emptyList())
              .setVersion(1)
              .build();
      HoodieInstant rollback =
          table
              .getMetaClient()
              .createNewInstant(
                  HoodieInstant.State.REQUESTED,
                  HoodieTimeline.ROLLBACK_ACTION,
                  table.getWriteClient().createNewInstantTime(false));
      Throwable refused =
          assertThrows(
              IllegalStateException.class, () -> stale[0].saveToRollbackRequested(rollback, plan));
      assertTrue(
          refused.getMessage().contains("is recorded by Iceberg snapshot"), refused.getMessage());
      assertTrue(
          table.getMetaClient().reloadActiveTimeline().getRollbackTimeline().empty(),
          "no rollback plan may be written");
    }
  }

  /**
   * A merge-on-read update writes the new version of a row to a new data file, which an equality
   * delete committed by another writer before it does not apply to. The update's publish fails on
   * that delete instead of keeping a row the other writer deleted.
   */
  @Test
  void aMergeOnReadUpdateFailsOnAForeignEqualityDelete() {
    String tableName = "concurrent_" + UUID.randomUUID().toString().replace("-", "_");
    try (TestJavaHudiTable table =
        create(tableName, HoodieTableType.MERGE_ON_READ, settings(false, tableName))) {
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      String basePath = table.getBasePath();
      long[] foreign = new long[1];
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () -> foreign[0] = commitForeignEqualityDelete(icebergTable(basePath)));
      Throwable failure =
          assertThrows(Throwable.class, () -> table.upsertRecords(inserts.subList(0, 1), true));
      assertTrue(hasCause(failure, HoodieWriteConflictException.class), failure.toString());
      assertEquals(foreign[0], icebergTable(basePath).currentSnapshot().snapshotId());
    }
  }

  /**
   * A merge-on-read delete of every row of a data file removes the file. Another writer's update of
   * one of its rows, a deletion vector on the file and an append of the new version, that lands
   * while the delete's Iceberg commit retries fails the delete, rather than leaving the new
   * versions of rows the delete removed.
   */
  @Test
  void aDeleteOfAWholeFileFailsOnAForeignUpdateDuringTheIcebergRetry() {
    String tableName = "concurrent_" + UUID.randomUUID().toString().replace("-", "_");
    Properties settings = settings(true, tableName);
    try (TestJavaHudiTable table = create(tableName, HoodieTableType.MERGE_ON_READ, settings)) {
      Supplier<Table> iceberg = icebergTableSupplier(settings, tableName, table.getBasePath());
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(ROWS, true);
      String baseFile = onlyBaseFile(table);
      long[] foreign = new long[1];
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () ->
              InterleavingInMemoryCatalog.BEFORE_NEXT_COMMIT.put(
                  tableName,
                  () -> {
                    commitForeignDelete(iceberg.get(), baseFile, null, 0);
                    foreign[0] = commitForeignMetadataOnlyAppend(iceberg.get());
                  }));
      Throwable failure = assertThrows(Throwable.class, () -> table.deleteRecords(inserts, true));
      assertTrue(hasCause(failure, HoodieWriteConflictException.class), failure.toString());
      assertEquals(foreign[0], iceberg.get().currentSnapshot().snapshotId());
    }
  }

  /**
   * Records, through the Iceberg API, an equality delete file of another writer; only its metadata.
   */
  private static long commitForeignEqualityDelete(Table icebergTable) {
    int keyField = icebergTable.schema().findField("key").fieldId();
    icebergTable
        .newRowDelta()
        .addDeletes(
            org.apache.iceberg.FileMetadata.deleteFileBuilder(icebergTable.spec())
                .ofEqualityDeletes(keyField)
                .withPath(
                    icebergTable.location() + "/iceberg-data/eq-" + UUID.randomUUID() + ".parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(100)
                .withRecordCount(1)
                .build())
        .commit();
    icebergTable.refresh();
    return icebergTable.currentSnapshot().snapshotId();
  }

  /** Records, through the Iceberg API, an append of another writer; only its metadata. */
  private static long commitForeignMetadataOnlyAppend(Table icebergTable) {
    icebergTable
        .newFastAppend()
        .appendFile(
            org.apache.iceberg.DataFiles.builder(icebergTable.spec())
                .withPath(
                    icebergTable.location() + "/iceberg-data/new-" + UUID.randomUUID() + ".parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(100)
                .withRecordCount(1)
                .build())
        .commit();
    icebergTable.refresh();
    return icebergTable.currentSnapshot().snapshotId();
  }

  static Stream<Arguments> tableTypes() {
    return Stream.of(HoodieTableType.values()).map(Arguments::of);
  }

  /**
   * Appends a copy of a Hudi base file through the Iceberg API, as another writer appending rows
   * that Hudi does not know of.
   */
  @SneakyThrows
  static long commitForeignAppendOfACopy(Table icebergTable, String baseFile) {
    org.apache.hadoop.fs.Path source = new org.apache.hadoop.fs.Path(baseFile);
    org.apache.hadoop.fs.Path copy =
        new org.apache.hadoop.fs.Path(
            icebergTable.location() + "/iceberg-data/foreign-" + UUID.randomUUID() + ".parquet");
    org.apache.hadoop.fs.FileSystem fs = source.getFileSystem(new Configuration());
    org.apache.hadoop.fs.FileUtil.copy(fs, source, fs, copy, false, new Configuration());
    FileScanTask task = null;
    try (CloseableIterable<FileScanTask> tasks = icebergTable.newScan().planFiles()) {
      for (FileScanTask candidate : tasks) {
        task = candidate;
      }
    }
    icebergTable
        .newFastAppend()
        .appendFile(
            org.apache.iceberg.DataFiles.builder(icebergTable.spec())
                .withPath(copy.toString())
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(fs.getFileStatus(copy).getLen())
                .withRecordCount(task.file().recordCount())
                .build())
        .commit();
    icebergTable.refresh();
    return icebergTable.currentSnapshot().snapshotId();
  }

  static String causeMessages(Throwable thrown) {
    StringBuilder messages = new StringBuilder();
    for (Throwable t = thrown; t != null; t = t.getCause() == t ? null : t.getCause()) {
      messages.append(t.getMessage()).append(" | ");
    }
    return messages.toString();
  }

  static Properties settings(boolean throughCatalog, String tableName) {
    Properties settings = new Properties();
    // A merge-on-read table is published as base files with deletion vectors, so its log files may
    // hold positional deletes only; copy-on-write ignores the setting.
    settings.setProperty(HudiPositionalDeleteExtractor.UPDATES_AS_DELETES_AND_INSERTS, "true");
    settings.setProperty(
        HoodieTableConfig.TABLE_FORMAT.key(), IcebergTableFormatWithInterleavedCommits.NAME);
    settings.setProperty(IcebergFormatConfig.FORMAT_VERSION, "3");
    // The in-memory index can index log files, so a merge-on-read insert would go to a log file
    // rather than into the small base file.
    settings.setProperty(HoodieIndexConfig.INDEX_TYPE.key(), HoodieIndex.IndexType.SIMPLE.name());
    if (throughCatalog) {
      String catalogName = "catalog_" + tableName;
      settings.setProperty(IcebergFormatConfig.CATALOG_NAME, catalogName);
      settings.setProperty(
          IcebergFormatConfig.CATALOG_IMPL, InterleavingInMemoryCatalog.class.getName());
      settings.setProperty(IcebergFormatConfig.NAMESPACE, "db");
      IcebergCatalogConfig catalogConfig =
          IcebergCatalogConfig.builder()
              .catalogName(catalogName)
              .catalogImpl(InterleavingInMemoryCatalog.class.getName())
              .catalogOptions(Collections.emptyMap())
              .build();
      IcebergTableManager.of(new Configuration())
          .tableExists(catalogConfig, TableIdentifier.of(Namespace.of("db"), tableName), "");
      InterleavingInMemoryCatalog.LOADED.get(catalogName).createNamespace(Namespace.of("db"));
    }
    return settings;
  }

  static Supplier<Table> icebergTableSupplier(
      Properties settings, String tableName, String basePath) {
    String catalogName = settings.getProperty(IcebergFormatConfig.CATALOG_NAME);
    if (catalogName == null) {
      return () -> icebergTable(basePath);
    }
    return () ->
        InterleavingInMemoryCatalog.LOADED
            .get(catalogName)
            .loadTable(TableIdentifier.of(Namespace.of("db"), tableName));
  }

  /**
   * Hudi does not copy the format's writer settings into {@code hoodie.properties} when it creates
   * a table, so they are written before the first commit and the table is opened again.
   */
  static TestJavaHudiTable create(
      String tableName, HoodieTableType tableType, Properties settings) {
    return create(tempDir, tableName, tableType, settings);
  }

  static TestJavaHudiTable create(
      Path directory, String tableName, HoodieTableType tableType, Properties settings) {
    try (TestJavaHudiTable created =
        TestJavaHudiTable.forStandardSchema(tableName, directory, null, tableType, settings)) {
      HoodieTableMetaClient metaClient = created.getMetaClient();
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), settings);
    }
    return TestJavaHudiTable.forStandardSchema(tableName, directory, null, tableType, settings);
  }

  static String onlyBaseFile(TestJavaHudiTable table) {
    List<String> baseFiles = table.getAllLatestBaseFilePaths();
    assertEquals(1, baseFiles.size(), "the rows must be in one file group: " + baseFiles);
    return baseFiles.get(0);
  }

  /**
   * Deletes rows of a data file with a deletion vector, as Iceberg's Spark writer commits a
   * merge-on-read DELETE: validated from the snapshot its scan read, requiring the data file to
   * still exist and refusing a delete file added to it since.
   *
   * @param scanSnapshotId the snapshot the delete's scan read, or null for the current one
   * @return the snapshot the delete committed
   */
  @SneakyThrows
  static long commitForeignDelete(
      Table icebergTable, String dataFile, Long scanSnapshotId, long... positions) {
    long scanned =
        scanSnapshotId == null ? icebergTable.currentSnapshot().snapshotId() : scanSnapshotId;
    FileScanTask task = null;
    try (CloseableIterable<FileScanTask> tasks =
        icebergTable.newScan().useSnapshot(scanned).planFiles()) {
      for (FileScanTask candidate : tasks) {
        if (new StoragePath(candidate.file().location())
            .getName()
            .equals(new StoragePath(dataFile).getName())) {
          task = candidate;
        }
      }
    }
    assertTrue(task != null, "the data file is not in snapshot " + scanned + ": " + dataFile);
    OutputFile out =
        OutputFileFactory.builderFor(icebergTable, 1, 1)
            .format(FileFormat.PUFFIN)
            .build()
            .newOutputFile()
            .encryptingOutputFile();
    DVFileWriter writer = new BaseDVFileWriter(() -> out, path -> null);
    for (long position : positions) {
      writer.delete(task.file().location(), position, task.spec(), task.file().partition());
    }
    writer.close();
    RowDelta rowDelta =
        icebergTable
            .newRowDelta()
            .validateFromSnapshot(scanned)
            .validateDataFilesExist(Collections.singletonList(task.file().location()))
            .validateDeletedFiles()
            .validateNoConflictingDeleteFiles();
    writer.result().deleteFiles().forEach(rowDelta::addDeletes);
    rowDelta.commit();
    icebergTable.refresh();
    return icebergTable.currentSnapshot().snapshotId();
  }

  private static List<String> removedDataFileNames(Table icebergTable, Snapshot snapshot) {
    List<String> names = new ArrayList<>();
    for (DataFile file : snapshot.removedDataFiles(icebergTable.io())) {
      names.add(new StoragePath(file.location()).getName());
    }
    return names;
  }

  /**
   * Counts the live rows from the table metadata: the rows of each live data file less those its
   * deletion vector deletes. The in-memory catalog's file IO cannot open the data files Hudi wrote,
   * so for a path-based table the count is checked against the rows Iceberg's reader returns.
   */
  @SneakyThrows
  static long rowCount(Table icebergTable) {
    icebergTable.refresh();
    long rows = 0;
    try (CloseableIterable<FileScanTask> tasks = icebergTable.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        rows += task.file().recordCount();
        for (DeleteFile deleteFile : task.deletes()) {
          rows -= deleteFile.recordCount();
        }
      }
    }
    if (!(icebergTable.io() instanceof InMemoryFileIO)) {
      // See IcebergTableAssertions#icebergRowCount for why no column is read.
      try (CloseableIterable<Record> records =
          IcebergGenerics.read(icebergTable).select().build()) {
        assertEquals(rows, StreamSupport.stream(records.spliterator(), false).count());
      }
    }
    return rows;
  }

  @SneakyThrows
  static List<String> recordKeys(HoodieTableMetaClient metaClient, String baseFile) {
    List<String> keys = new ArrayList<>();
    try (ClosableIterator<HoodieKey> iterator =
        HoodieIOFactory.getIOFactory(metaClient.getStorage())
            .getFileFormatUtils(new StoragePath(baseFile))
            .getHoodieKeyIterator(metaClient.getStorage(), new StoragePath(baseFile))) {
      iterator.forEachRemaining(key -> keys.add(key.getRecordKey()));
    }
    return keys;
  }

  static boolean hasCause(Throwable thrown, Class<? extends Throwable> type) {
    for (Throwable t = thrown; t != null; t = t.getCause() == t ? null : t.getCause()) {
      if (type.isInstance(t)) {
        return true;
      }
    }
    return false;
  }
}
