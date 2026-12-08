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

import static org.apache.hudi.hadoop.fs.HadoopFSUtils.getStorageConf;
import static org.apache.xtable.IcebergTableAssertions.assertNothingPending;
import static org.apache.xtable.IcebergTableAssertions.completedCommitTimes;
import static org.apache.xtable.IcebergTableAssertions.icebergTable;
import static org.apache.xtable.IcebergTableAssertions.reconstructedTimeline;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.SparkPlan;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import org.apache.hudi.client.HoodieReadClient;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.storage.StoragePath;

import scala.collection.JavaConverters;

import org.apache.xtable.hudi.HudiTestUtil;

/**
 * A secondary index created with Hudi SQL on a table using the Iceberg table format lives in the
 * Hudi metadata table. Hudi reads have to return the same rows with the index as without it while
 * reading fewer files, and Iceberg reads, which do not know the index, have to return them too.
 *
 * <p>Column stats and partition stats are off, so only the secondary index can prune files.
 */
class ITIcebergSecondaryIndex {
  private static final String INDEX = "idx_category";
  private static final String INDEX_PARTITION = "secondary_index_" + INDEX;
  private static final int FILES = 4;
  private static final int ROWS_PER_FILE = 5;

  @TempDir public static Path tempDir;

  private static SparkSession spark;

  @BeforeAll
  static void setupOnce() {
    SparkConf sparkConf =
        HudiTestUtil.getSparkConf(tempDir)
            .set("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .set(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
            .set("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
            .set("spark.sql.warehouse.dir", tempDir.resolve("warehouse").toString());
    spark =
        SparkSession.builder().config(HoodieReadClient.addHoodieSupport(sparkConf)).getOrCreate();
    spark.conf().set("hoodie.metadata.enable", "true");
    // The secondary index maps to record keys, which the record index maps to files.
    spark.conf().set("hoodie.metadata.global.record.level.index.enable", "true");
    spark.conf().set("hoodie.metadata.index.column.stats.enable", "false");
    spark.conf().set("hoodie.metadata.index.partition.stats.enable", "false");
    // Compaction runs only where a test calls it, so the latest commit is the latest write.
    spark.conf().set("hoodie.compact.inline", "false");
    // Every insert writes a file of its own.
    spark.conf().set("hoodie.parquet.small.file.limit", "0");
    spark
        .conf()
        .set(
            "hoodie.write.lock.provider",
            "org.apache.hudi.core.transaction.lock.InProcessLockProvider");
  }

  @AfterAll
  static void teardown() {
    if (spark != null) {
      spark.stop();
    }
  }

  @ParameterizedTest
  @CsvSource({
    "COPY_ON_WRITE,false",
    "COPY_ON_WRITE,true",
    "MERGE_ON_READ,false",
    "MERGE_ON_READ,true"
  })
  void indexFollowsWritesAndTableServices(HoodieTableType tableType, boolean partitioned) {
    TestTable table = createPopulatedTable(tableType, partitioned);
    createIndex(table);
    assertLookupPrunesFiles(table, category(0, 1), key(0, 1));
    assertLookup(table, "missing");

    // a file added after the index was built
    table.insert(FILES);
    assertLookupPrunesFiles(table, category(FILES, 2), key(FILES, 2));

    // an update moves a key from one value to another, which a key of another file already has
    table.sql("UPDATE %s SET category = '%s', ts = 2 WHERE id = '%s'", category(1, 1), key(0, 1));
    assertLookup(table, category(0, 1));
    assertLookupPrunesFiles(table, category(1, 1), key(0, 1), key(1, 1));

    // an update that keeps the indexed value
    table.sql("UPDATE %s SET ts = 3 WHERE id = '%s'", key(2, 2));
    assertLookupPrunesFiles(table, category(2, 2), key(2, 2));

    table.sql("DELETE FROM %s WHERE id = '%s'", key(3, 3));
    assertLookup(table, category(3, 3));
    assertLookupPrunesFiles(table, category(3, 4), key(3, 4));

    if (tableType == HoodieTableType.MERGE_ON_READ) {
      spark
          .sql("CALL run_compaction(op => 'scheduleandexecute', table => '" + table.name + "')")
          .collectAsList();
      assertEquals(
          1,
          reconstructedTimeline(table.basePath)
              .getCommitAndReplaceTimeline()
              .filterCompletedInstants()
              .countInstants(),
          "the compaction completes as the only commit of a merge-on-read table");
      assertLookup(table, category(0, 1));
      assertLookupPrunesFiles(table, category(1, 1), key(0, 1), key(1, 1));
      assertLookup(table, category(3, 3));
    }

    spark.sql("CALL run_clustering(table => '" + table.name + "')").collectAsList();
    assertLookup(table, category(0, 1));
    assertLookup(table, category(1, 1), key(0, 1), key(1, 1));
    assertLookup(table, category(3, 3));
    // clustering may leave a single file, so files are added to tell whether the index prunes
    table.insert(FILES + 1);
    table.insert(FILES + 2);
    assertLookupPrunesFiles(table, category(FILES + 1, 0), key(FILES + 1, 0));
    assertLookupPrunesFiles(table, category(1, 1), key(0, 1), key(1, 1));
    assertIcebergMatchesHudi(table);
  }

  @ParameterizedTest
  @CsvSource({
    "COPY_ON_WRITE,false",
    "COPY_ON_WRITE,true",
    "MERGE_ON_READ,false",
    "MERGE_ON_READ,true"
  })
  void rollbackRestoresTheIndexedValues(HoodieTableType tableType, boolean partitioned) {
    TestTable table = createPopulatedTable(tableType, partitioned);
    createIndex(table);
    table.sql("UPDATE %s SET category = 'changed', ts = 2 WHERE id = '%s'", key(0, 1));
    assertLookupPrunesFiles(table, "changed", key(0, 1));

    List<String> commits = completedCommitTimes(reconstructedTimeline(table.basePath));
    String update = commits.get(commits.size() - 1);
    spark
        .sql(
            String.format(
                "CALL rollback_to_instant(table => '%s', instant_time => '%s')",
                table.name, update))
        .collectAsList();
    assertLookup(table, "changed");
    assertLookupPrunesFiles(table, category(0, 1), key(0, 1));
    assertIcebergMatchesHudi(table);
  }

  @ParameterizedTest
  @CsvSource({
    "COPY_ON_WRITE,false",
    "COPY_ON_WRITE,true",
    "MERGE_ON_READ,false",
    "MERGE_ON_READ,true"
  })
  void droppedIndexLeavesTheTableReadableAndWritable(
      HoodieTableType tableType, boolean partitioned) {
    TestTable table = createPopulatedTable(tableType, partitioned);
    createIndex(table);
    table.sql("DROP INDEX " + INDEX + " ON %s");
    assertFalse(indexPartitions(table).contains(INDEX_PARTITION));
    assertLookup(table, category(0, 1), key(0, 1));

    table.sql("UPDATE %s SET category = 'changed', ts = 2 WHERE id = '%s'", key(0, 1));
    assertLookup(table, "changed", key(0, 1));
    assertLookup(table, category(0, 1));
    assertIcebergMatchesHudi(table);
  }

  /**
   * Building an index completes an indexing instant in Hudi without changing a data file, and Hudi
   * calls no table format hook for it, so no Iceberg snapshot records the instant. It still has to
   * be reported completed, as the native format does.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void indexingInstantIsCompletedInTheReconstructedTimeline(HoodieTableType tableType) {
    TestTable table = createPopulatedTable(tableType);
    createIndex(table);
    assertNothingPending(reconstructedTimeline(table.basePath));
    table.insert(FILES);
    assertNothingPending(reconstructedTimeline(table.basePath));
  }

  /** A build that died before Hudi completed it must not be taken for a completed one. */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void unfinishedIndexingInstantStaysPending(HoodieTableType tableType) throws IOException {
    TestTable table = createPopulatedTable(tableType);
    createIndex(table);
    HoodieTableMetaClient metaClient = metaClient(table);
    HoodieInstant completed =
        metaClient.getActiveTimeline().filterCompletedIndexTimeline().lastInstant().get();
    assertTrue(
        metaClient
            .getStorage()
            .deleteFile(
                new StoragePath(
                    metaClient.getTimelinePath(),
                    metaClient.getInstantFileNameGenerator().getFileName(completed))));

    HoodieTimeline timeline = reconstructedTimeline(table.basePath);
    assertTrue(timeline.filterCompletedIndexTimeline().empty());
    assertEquals(
        Collections.singletonList(completed.requestedTime()),
        timeline.filterPendingIndexTimeline().getInstants().stream()
            .map(HoodieInstant::requestedTime)
            .collect(Collectors.toList()));
  }

  private static TestTable createPopulatedTable(HoodieTableType tableType) {
    return createPopulatedTable(tableType, false);
  }

  /** A partitioned table has the files spread over two partitions. */
  private static TestTable createPopulatedTable(HoodieTableType tableType, boolean partitioned) {
    boolean mergeOnRead = tableType == HoodieTableType.MERGE_ON_READ;
    String name = "si_" + UUID.randomUUID().toString().replace('-', '_');
    TestTable table = new TestTable(name, tempDir.resolve(name).toUri().toString());
    spark.sql(
        String.format(
            "CREATE TABLE %s (id STRING, category STRING, ts BIGINT, region STRING) USING hudi"
                + " TBLPROPERTIES (type = '%s', primaryKey = 'id',"
                + " 'hoodie.table.format' = 'ICEBERG'%s)%s LOCATION '%s'",
            name,
            mergeOnRead ? "mor" : "cow",
            // The writer settings the format needs to publish deletion vectors. They also need
            // commit time ordering, which a table without an ordering field has.
            mergeOnRead
                ? ", '"
                    + MergeOnReadAssertions.UPDATES_AS_DELETES_AND_INSERTS
                    + "' = 'true', 'hoodie.index.type' = 'SIMPLE'"
                : "",
            partitioned ? " PARTITIONED BY (region)" : "",
            table.basePath));
    for (int file = 0; file < FILES; file++) {
      table.insert(file);
    }
    assertEquals(
        "ICEBERG",
        metaClient(table).getTableFormat().getName(),
        "the table has to use the Iceberg table format");
    assertEquals(partitioned, icebergTable(table.basePath).spec().isPartitioned());
    return table;
  }

  private static HoodieTableMetaClient metaClient(TestTable table) {
    return HoodieTableMetaClient.builder()
        .setConf(getStorageConf(new Configuration()))
        .setBasePath(table.basePath)
        .build();
  }

  private static void createIndex(TestTable table) {
    table.sql("CREATE INDEX " + INDEX + " ON %s (category)");
    assertTrue(
        indexPartitions(table).contains(INDEX_PARTITION),
        "metadata table partitions: " + indexPartitions(table));
  }

  private static Set<String> indexPartitions(TestTable table) {
    return metaClient(table).getTableConfig().getMetadataPartitions();
  }

  private static String key(int file, int row) {
    return "key_" + file + "_" + row;
  }

  /** Unique per row, with the values of every file spread over the same range. */
  private static String category(int file, int row) {
    return "category_" + row + "_" + file;
  }

  private static void assertLookupPrunesFiles(
      TestTable table, String category, String... expectedKeys) {
    assertLookup(table, category, expectedKeys);
    long withIndex = filesRead(hudiLookup(table, category, true));
    long withoutIndex = filesRead(hudiLookup(table, category, false));
    assertTrue(
        withIndex > 0 && withIndex < withoutIndex,
        "files read for " + category + ": " + withIndex + " of " + withoutIndex);
  }

  private static void assertLookup(TestTable table, String category, String... expectedKeys) {
    List<String> expected = Arrays.stream(expectedKeys).sorted().collect(Collectors.toList());
    assertEquals(
        expected, keys(hudiLookup(table, category, false)), "Hudi without index: " + category);
    assertEquals(expected, keys(hudiLookup(table, category, true)), "Hudi with index: " + category);
    assertEquals(
        expected,
        keys(
            spark
                .read()
                .format("iceberg")
                .load(table.basePath)
                .where("category = '" + category + "'")
                .select("id")),
        "Iceberg: " + category);
  }

  private static Dataset<Row> hudiLookup(TestTable table, String category, boolean dataSkipping) {
    return spark
        .read()
        .format("hudi")
        .option("hoodie.metadata.enable", "true")
        .option("hoodie.enable.data.skipping", String.valueOf(dataSkipping))
        .load(table.basePath)
        .where("category = '" + category + "'")
        .select("id");
  }

  private static List<String> keys(Dataset<Row> rows) {
    return rows.collectAsList().stream()
        .map(row -> row.getString(0))
        .sorted()
        .collect(Collectors.toList());
  }

  /** The number of files the scan of the query read, from the metrics of its execution. */
  private static long filesRead(Dataset<Row> rows) {
    rows.collectAsList();
    List<SparkPlan> scans =
        JavaConverters.seqAsJavaList(rows.queryExecution().executedPlan().collectLeaves()).stream()
            .filter(plan -> plan.metrics().contains("numFiles"))
            .collect(Collectors.toList());
    assertEquals(1, scans.size(), "file scans of " + rows.queryExecution().executedPlan());
    return scans.get(0).metrics().apply("numFiles").value();
  }

  private static void assertIcebergMatchesHudi(TestTable table) {
    List<String> hudiRows = rows("hudi", table);
    assertFalse(hudiRows.isEmpty());
    assertEquals(hudiRows, rows("iceberg", table));
  }

  private static List<String> rows(String format, TestTable table) {
    List<String> rows =
        spark
            .read()
            .format(format)
            .load(table.basePath)
            .select("id", "category", "ts", "region")
            .collectAsList()
            .stream()
            .map(row -> row.mkString("|"))
            .collect(Collectors.toList());
    Collections.sort(rows);
    return rows;
  }

  private static final class TestTable {
    private final String name;
    private final String basePath;

    private TestTable(String name, String basePath) {
      this.name = name;
      this.basePath = basePath;
    }

    /** Runs a statement whose first format argument is the table name. */
    private void sql(String statement, Object... args) {
      Object[] withName = new Object[args.length + 1];
      withName[0] = name;
      System.arraycopy(args, 0, withName, 1, args.length);
      spark.sql(String.format(statement, withName));
    }

    /** Inserts the rows of one file. */
    private void insert(int file) {
      StringBuilder values = new StringBuilder();
      for (int row = 0; row < ROWS_PER_FILE; row++) {
        values
            .append(row == 0 ? "" : ", ")
            .append(
                String.format(
                    "('%s', '%s', 1, 'region_%d')", key(file, row), category(file, row), file % 2));
      }
      sql("INSERT INTO %s VALUES " + values);
    }
  }
}
