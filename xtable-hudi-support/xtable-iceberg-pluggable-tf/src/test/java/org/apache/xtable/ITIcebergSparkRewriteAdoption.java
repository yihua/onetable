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

import static org.apache.xtable.ITIcebergConcurrentWriters.rowCount;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.hudi.DataSourceUtils;
import org.apache.hudi.client.HoodieReadClient;
import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieWriteConflictException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.spark.actions.SparkActions;

import org.apache.xtable.hudi.HudiTestUtil;

/**
 * Another writer changes the table through Iceberg's own engine: a copy-on-write DELETE, UPDATE and
 * MERGE, which remove Hudi base files and add files with their remaining rows, and a rewrite of the
 * data files, as Iceberg's compaction does. On a table that adopts the changes of other writers,
 * the next Hudi write adopts each of them, and Hudi and Iceberg readers then read the same rows.
 */
class ITIcebergSparkRewriteAdoption {
  @TempDir public static Path tempDir;

  private static SparkSession spark;

  @BeforeAll
  static void setupOnce() {
    // Iceberg's own engine for the other writer's DML, without Delta's extension, which
    // intercepts row-level statements on any table.
    SparkConf conf =
        HoodieReadClient.addHoodieSupport(HudiTestUtil.getSparkConf(tempDir))
            .set(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                    + "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .set(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
            .set("spark.sql.catalog.ice_path", "org.apache.iceberg.spark.SparkCatalog")
            .set("spark.sql.catalog.ice_path.type", "hadoop")
            .set("spark.sql.catalog.ice_path.warehouse", tempDir.resolve("ice").toString());
    spark = SparkSession.builder().config(conf).getOrCreate();
  }

  @AfterAll
  static void teardown() {
    if (spark != null) {
      spark.stop();
    }
  }

  private static Properties adopting() {
    Properties settings = MergeOnReadAssertions.deletionVectorTable(8);
    settings.setProperty(
        HoodieTableConfig.TABLE_FORMAT.key(), IcebergTableFormatWithInterleavedCommits.NAME);
    settings.setProperty(IcebergFormatConfig.FORMAT_VERSION, "3");
    settings.setProperty("hoodie.parquet.small.file.limit", "0");
    return settings;
  }

  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void copyOnWriteDmlAndARewriteOfAnotherWriterAreAdopted(HoodieTableType tableType) {
    String tableName = "rewrite_" + UUID.randomUUID().toString().replace("-", "_");
    // A path-based Iceberg table keeps its metadata where a Hadoop catalog looks for it, so a Hudi
    // table under the catalog's warehouse is the catalog table db.<name> for Spark's Iceberg SQL.
    String location = tempDir.resolve("ice").resolve("db").resolve(tableName).toString();
    Properties settings = adopting();
    try (TestJavaHudiTable created =
        TestJavaHudiTable.forStandardSchemaAtBasePath(
            tableName, location, null, tableType, settings)) {
      HoodieTableMetaClient metaClient = created.getMetaClient();
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), settings);
    }
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchemaAtBasePath(
            tableName, location, null, tableType, settings)) {
      String basePath = table.getBasePath();
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(10, true);
      inserts.addAll(table.insertRecords(10, true));
      icebergTable(basePath)
          .updateProperties()
          .set(TableProperties.DELETE_MODE, "copy-on-write")
          .set(TableProperties.UPDATE_MODE, "copy-on-write")
          .set(TableProperties.MERGE_MODE, "copy-on-write")
          .commit();
      String iceberg = "ice_path.db." + tableName;
      String deleted = inserts.get(0).getRecordKey();
      String updated = inserts.get(11).getRecordKey();
      String merged = inserts.get(12).getRecordKey();

      spark.sql(String.format("DELETE FROM %s WHERE key = '%s'", iceberg, deleted));
      spark.sql(
          String.format(
              "UPDATE %s SET string_field = 'updated by iceberg' WHERE key = '%s'",
              iceberg, updated));
      spark.sql(
          String.format(
              "MERGE INTO %s t USING (SELECT key FROM %s WHERE key = '%s') s ON t.key = s.key"
                  + " WHEN MATCHED THEN UPDATE SET t.int_field = 4242",
              iceberg, iceberg, merged));
      assertEquals(19, rowCount(icebergTable(basePath)));

      table.upsertRecords(inserts.subList(5, 6), true);

      assertIcebergMatchesHudi(spark, basePath);
      assertEquals(19, rowCount(icebergTable(basePath)));
      List<Row> hudi =
          spark
              .read()
              .format("hudi")
              .load(basePath)
              .where(String.format("key in ('%s', '%s', '%s')", deleted, updated, merged))
              .select("key", "string_field", "int_field")
              .collectAsList();
      assertEquals(2, hudi.size(), "the deleted row is gone from Hudi: " + hudi);
      for (Row row : hudi) {
        if (row.getString(0).equals(updated)) {
          assertEquals("updated by iceberg", row.getString(1));
        } else {
          assertEquals(4242, row.getInt(2));
        }
      }

      SparkActions.get(spark)
          .rewriteDataFiles(icebergTable(basePath))
          .option("rewrite-all", "true")
          .execute();
      table.upsertRecords(inserts.subList(6, 7), true);

      assertIcebergMatchesHudi(spark, basePath);
      assertEquals(19, rowCount(icebergTable(basePath)));
      assertNothingPending(reconstructedTimeline(basePath));
    }
  }

  /**
   * On a merge-on-read table, Hudi updates a row by deleting it from its base file and writing the
   * new version to another file. A copy-on-write DELETE of another writer then replaces that base
   * file. Adopting it deletes only the rows the base file still held, so the updated rows stay.
   */
  @Test
  void aCopyOnWriteDeleteOfABaseFileWithUpdatedRowsKeepsTheUpdates() {
    String tableName = "rewrite_" + UUID.randomUUID().toString().replace("-", "_");
    try (TestJavaHudiTable table = newTable(tableName, HoodieTableType.MERGE_ON_READ)) {
      String basePath = table.getBasePath();
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(10, true);
      table.upsertRecords(inserts.subList(0, 2), true);
      copyOnWriteDml(basePath);
      spark.sql(
          String.format(
              "DELETE FROM %s WHERE key = '%s'",
              icebergName(tableName), inserts.get(9).getRecordKey()));
      assertEquals(9, rowCount(icebergTable(basePath)));

      table.upsertRecords(inserts.subList(5, 6), true);

      assertIcebergMatchesHudi(spark, basePath);
      assertEquals(9, rowCount(icebergTable(basePath)));
      assertEquals(
          2,
          spark
              .read()
              .format("hudi")
              .load(basePath)
              .where(
                  String.format(
                      "key in ('%s', '%s')",
                      inserts.get(0).getRecordKey(), inserts.get(1).getRecordKey()))
              .count(),
          "the rows Hudi updated before the delete must stay");
    }
  }

  /**
   * Another writer appends rows and, while the next Hudi write adopts them, deletes one with a
   * copy-on-write DELETE that replaces the appended file. The adoption fails as a conflict rather
   * than keep the deleted row, and the next write adopts both changes.
   */
  @Test
  void aDeleteOfAnAppendedRowWhileItIsAdoptedIsNotLost() throws Exception {
    String tableName = "rewrite_" + UUID.randomUUID().toString().replace("-", "_");
    try (TestJavaHudiTable table = newTable(tableName, HoodieTableType.COPY_ON_WRITE)) {
      String basePath = table.getBasePath();
      List<HoodieRecord<HoodieAvroPayload>> inserts = table.insertRecords(10, true);
      copyOnWriteDml(basePath);
      String iceberg = icebergName(tableName);
      List<String> sourceKeys = new ArrayList<>();
      inserts.subList(0, 3).forEach(record -> sourceKeys.add("'" + record.getRecordKey() + "'"));
      spark
          .table(iceberg)
          .where("key in (" + String.join(", ", sourceKeys) + ")")
          .withColumn("key", functions.concat(functions.col("key"), functions.lit("-appended")))
          .writeTo(iceberg)
          .append();
      String deleted = inserts.get(0).getRecordKey() + "-appended";
      IcebergTableFormatWithInterleavedCommits.BEFORE_NEXT_PUBLISH.put(
          table.getMetaClient().getBasePath().toString(),
          () -> spark.sql(String.format("DELETE FROM %s WHERE key = '%s'", iceberg, deleted)));

      Throwable failure =
          assertThrows(Throwable.class, () -> table.upsertRecords(inserts.subList(5, 6), true));
      assertTrue(
          ITIcebergConcurrentWriters.hasCause(failure, HoodieWriteConflictException.class),
          failure.toString());
      table.upsertRecords(inserts.subList(6, 7), true);

      assertIcebergMatchesHudi(spark, basePath);
      assertEquals(12, rowCount(icebergTable(basePath)));
      assertEquals(
          0,
          spark.read().format("hudi").load(basePath).where("key = '" + deleted + "'").count(),
          "the row the other writer deleted must stay deleted");
    }
  }

  /**
   * Iceberg's engine writes a decimal of precision up to 18 as a Parquet INT32 or INT64 holding the
   * unscaled value, where Hudi writes fixed-length bytes. Adopting the rows the other writer added
   * or updated keeps their values.
   */
  @Test
  void decimalsAnotherWriterKeepsAsUnscaledIntegersKeepTheirValues() {
    String tableName = "decimals_" + UUID.randomUUID().toString().replace("-", "_");
    String location = tempDir.resolve("ice").resolve("db").resolve(tableName).toString();
    hudiWrite(
            tableName,
            "SELECT 'k1' AS key, CAST(1.25 AS DECIMAL(7,2)) AS small,"
                + " CAST(1234567.89 AS DECIMAL(12,2)) AS large")
        .mode(SaveMode.Overwrite)
        .save(location);
    copyOnWriteDml(location);

    spark.sql(
        String.format(
            "MERGE INTO %s t USING (SELECT 'k1' AS key, CAST(12.34 AS DECIMAL(7,2)) AS small,"
                + " CAST(12345.67 AS DECIMAL(12,2)) AS large UNION ALL SELECT 'k2',"
                + " CAST(98765.43 AS DECIMAL(7,2)), CAST(9876543210.12 AS DECIMAL(12,2))) s"
                + " ON t.key = s.key WHEN MATCHED THEN UPDATE SET t.small = s.small,"
                + " t.large = s.large WHEN NOT MATCHED THEN INSERT (key, small, large)"
                + " VALUES (s.key, s.small, s.large)",
            icebergName(tableName)));
    hudiWrite(
            tableName,
            "SELECT 'k3' AS key, CAST(0.01 AS DECIMAL(7,2)) AS small,"
                + " CAST(1.00 AS DECIMAL(12,2)) AS large")
        .mode(SaveMode.Append)
        .save(location);

    String expected = "[[k1,12.34,12345.67], [k2,98765.43,9876543210.12], [k3,0.01,1.00]]";
    assertEquals(
        expected,
        spark
            .read()
            .format("hudi")
            .load(location)
            .select("key", "small", "large")
            .orderBy("key")
            .collectAsList()
            .toString(),
        "Hudi rows");
    assertEquals(
        expected,
        spark
            .read()
            .format("iceberg")
            .load(location)
            .select("key", "small", "large")
            .orderBy("key")
            .collectAsList()
            .toString(),
        "Iceberg rows");
  }

  private static DataFrameWriter<Row> hudiWrite(String tableName, String query) {
    return hudiWrite(tableName, query, HoodieTableType.COPY_ON_WRITE);
  }

  private static DataFrameWriter<Row> hudiWrite(
      String tableName, String query, HoodieTableType tableType) {
    return spark.sql(query).write().format("hudi").options(hudiOptions(tableName, tableType));
  }

  private static Map<String, String> hudiOptions(String tableName) {
    return hudiOptions(tableName, HoodieTableType.COPY_ON_WRITE);
  }

  private static Map<String, String> hudiOptions(String tableName, HoodieTableType tableType) {
    Map<String, String> options = new HashMap<>();
    Properties settings = adopting();
    for (String name : settings.stringPropertyNames()) {
      // The data source creates a table at the version its writer asks for.
      String option =
          name.equals(HoodieTableConfig.VERSION.key())
              ? HoodieWriteConfig.WRITE_TABLE_VERSION.key()
              : name;
      options.put(option, settings.getProperty(name));
    }
    options.put(HoodieWriteConfig.TBL_NAME.key(), tableName);
    options.put("hoodie.datasource.write.recordkey.field", "key");
    options.put("hoodie.datasource.write.partitionpath.field", "");
    options.put(
        "hoodie.datasource.write.keygenerator.class",
        "org.apache.hudi.keygen.NonpartitionedKeyGenerator");
    options.put("hoodie.record.merge.mode", "COMMIT_TIME_ORDERING");
    options.put("hoodie.datasource.write.table.type", tableType.name());
    return options;
  }

  /**
   * A clustering is pending on file groups another writer then updates. The next Hudi write adopts
   * the update and rolls the clustering back, rather than refuse the update and leave neither the
   * adoption nor the clustering able to commit; a new clustering then completes.
   */
  @Test
  void anUpdateOfAFileGroupPendingClusteringIsAdoptedAndRollsTheClusteringBack() throws Exception {
    String tableName = "clustering_" + UUID.randomUUID().toString().replace("-", "_");
    String location = tempDir.resolve("ice").resolve("db").resolve(tableName).toString();
    String rows =
        "SELECT 'k%d' AS key, CAST(%d AS DECIMAL(7,2)) AS small, CAST(0 AS DECIMAL(12,2)) AS large";
    hudiWrite(tableName, String.format(rows, 1, 1)).mode(SaveMode.Overwrite).save(location);
    hudiWrite(tableName, String.format(rows, 2, 2)).mode(SaveMode.Append).save(location);
    String clustering;
    try (SparkRDDWriteClient<?> client = writeClient(tableName, location)) {
      clustering = client.scheduleClustering(Option.empty()).get();
    }
    copyOnWriteDml(location);

    spark.sql(String.format("UPDATE %s SET small = 11 WHERE key = 'k1'", icebergName(tableName)));
    hudiWrite(tableName, String.format(rows, 3, 3)).mode(SaveMode.Append).save(location);

    HoodieTableMetaClient metaClient =
        HoodieTableMetaClient.builder()
            .setConf(HadoopFSUtils.getStorageConf(spark.sparkContext().hadoopConfiguration()))
            .setBasePath(location)
            .build();
    assertFalse(
        metaClient
            .getActiveTimeline()
            .filterPendingReplaceOrClusteringTimeline()
            .containsInstant(clustering),
        "the clustering the update conflicts with is rolled back");
    try (SparkRDDWriteClient<?> client = writeClient(tableName, location)) {
      String next = client.scheduleClustering(Option.empty()).get();
      client.cluster(next, true);
    }
    String expected = "[[k1,11.00], [k2,2.00], [k3,3.00]]";
    assertEquals(expected, keyAndSmall(spark.read().format("hudi").load(location)), "Hudi rows");
    assertEquals(
        expected, keyAndSmall(spark.read().format("iceberg").load(location)), "Iceberg rows");
  }

  /**
   * Another writer updates rows of two Hudi base files twice with merge-on-read DML, so its second
   * deletion vector for each file replaces its first, and each statement keeps the deletion vectors
   * of both files in one Puffin file. The next Hudi write adopts both updates, and each file then
   * has one deletion vector, with every deleted position.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void twoDeletionVectorsOfAnotherWriterForOneFileAreAdoptedAsOne(HoodieTableType tableType) {
    String tableName = "two_dvs_" + UUID.randomUUID().toString().replace("-", "_");
    String location = tempDir.resolve("ice").resolve("db").resolve(tableName).toString();
    hudiWrite(
            tableName,
            "SELECT concat('k', id) AS key, CAST(id AS DECIMAL(7,2)) AS small,"
                + " CAST(0 AS DECIMAL(12,2)) AS large FROM range(10)",
            tableType)
        .mode(SaveMode.Overwrite)
        .save(location);
    hudiWrite(
            tableName,
            "SELECT concat('k', id) AS key, CAST(id AS DECIMAL(7,2)) AS small,"
                + " CAST(0 AS DECIMAL(12,2)) AS large FROM range(11, 20)",
            tableType)
        .mode(SaveMode.Append)
        .save(location);
    icebergTable(location)
        .updateProperties()
        .set(TableProperties.DELETE_MODE, "merge-on-read")
        .set(TableProperties.UPDATE_MODE, "merge-on-read")
        .set(TableProperties.MERGE_MODE, "merge-on-read")
        .commit();

    spark.sql(
        String.format(
            "UPDATE %s SET small = small + 100 WHERE key IN ('k1', 'k11')",
            icebergName(tableName)));
    spark.sql(
        String.format(
            "UPDATE %s SET small = small + 100 WHERE key IN ('k2', 'k12')",
            icebergName(tableName)));
    hudiWrite(
            tableName,
            "SELECT 'k10' AS key, CAST(10 AS DECIMAL(7,2)) AS small,"
                + " CAST(0 AS DECIMAL(12,2)) AS large",
            tableType)
        .mode(SaveMode.Append)
        .save(location);

    for (FileScanTask task : icebergTable(location).newScan().planFiles()) {
      assertTrue(
          task.deletes().size() <= 1,
          "at most one deletion vector for " + task.file().location() + ": " + task.deletes());
    }
    String expected =
        "[[k0,0.00], [k1,101.00], [k10,10.00], [k11,111.00], [k12,112.00], [k13,13.00],"
            + " [k14,14.00], [k15,15.00], [k16,16.00], [k17,17.00], [k18,18.00], [k19,19.00],"
            + " [k2,102.00], [k3,3.00], [k4,4.00], [k5,5.00], [k6,6.00], [k7,7.00], [k8,8.00],"
            + " [k9,9.00]]";
    assertEquals(expected, keyAndSmall(spark.read().format("hudi").load(location)), "Hudi rows");
    assertEquals(
        expected, keyAndSmall(spark.read().format("iceberg").load(location)), "Iceberg rows");
  }

  /**
   * Another writer runs merge-on-read MERGE batches that delete, update and insert rows, also rows
   * earlier adoptions wrote to Hudi base files; Hudi adopts after some batches. Hudi and Iceberg
   * readers read what a plain Iceberg table given the same batches holds, after every adoption.
   */
  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void mergeBatchesOfAnotherWriterAdoptedInStepsMatchAPlainIcebergTable(HoodieTableType tableType)
      throws Exception {
    String tableName = "batches_" + UUID.randomUUID().toString().replace("-", "_");
    String location = tempDir.resolve("ice").resolve("db").resolve(tableName).toString();
    String reference = "ice_path.db." + tableName + "_ref";
    // The tests of this class share the Spark session and run concurrently.
    String view = tableName + "_source";
    String initial =
        "SELECT concat('k', id) AS key, CAST(id AS DECIMAL(7,2)) AS small,"
            + " CAST(0 AS DECIMAL(12,2)) AS large FROM range(%d, %d)";
    hudiWrite(tableName, String.format(initial, 0, 50), tableType)
        .mode(SaveMode.Overwrite)
        .save(location);
    hudiWrite(tableName, String.format(initial, 50, 100), tableType)
        .mode(SaveMode.Append)
        .save(location);
    spark.sql(
        String.format(
            "CREATE TABLE %s USING iceberg TBLPROPERTIES ('format-version'='3') AS %s",
            reference, String.format(initial, 0, 100)));
    for (String table : new String[] {icebergName(tableName), reference}) {
      spark.sql(
          String.format(
              "ALTER TABLE %s SET TBLPROPERTIES ('write.delete.mode'='merge-on-read',"
                  + " 'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')",
              table));
    }
    for (int batch = 1; batch <= 6; batch++) {
      // Deletes and updates of rows of every earlier batch, and new rows.
      String source =
          String.format(
              "SELECT key, small + %1$d AS small, large, pmod(hash(key, %1$d), 4) = 0 AS del"
                  + " FROM %2$s WHERE pmod(hash(key, %1$d), 3) = 0 UNION ALL"
                  + " SELECT concat('n%1$d_', id), CAST(id AS DECIMAL(7,2)),"
                  + " CAST(%1$d AS DECIMAL(12,2)), false FROM range(20)",
              batch, reference);
      spark.sql(String.format("CREATE OR REPLACE TEMP VIEW %s AS %s", view, source));
      spark.sql("CACHE TABLE " + view);
      for (String table : new String[] {icebergName(tableName), reference}) {
        // Spark's catalog caches the table; Hudi committed to it since.
        spark.sql("REFRESH TABLE " + table);
        spark.sql(
            String.format(
                "MERGE INTO %s t USING %s s ON t.key = s.key"
                    + " WHEN MATCHED AND s.del THEN DELETE"
                    + " WHEN MATCHED THEN UPDATE SET t.small = s.small"
                    + " WHEN NOT MATCHED AND NOT s.del THEN INSERT (key, small, large)"
                    + " VALUES (s.key, s.small, s.large)",
                table, view));
      }
      spark.sql("UNCACHE TABLE " + view);
      if (batch % 2 == 0 || batch == 5) {
        try (SparkRDDWriteClient<?> client = writeClient(tableName, location, tableType)) {
          client.adoptExternalChanges();
        }
        String expected = keyAndSmall(spark.table(reference));
        assertEquals(
            expected,
            keyAndSmall(spark.read().format("hudi").load(location)),
            "Hudi rows after batch " + batch);
        assertEquals(
            expected,
            keyAndSmall(spark.read().format("iceberg").load(location)),
            "Iceberg rows after batch " + batch);
      }
    }
  }

  /**
   * Another writer runs merge-on-read MERGE batches, then a Hudi Spark SQL MERGE takes the pipeline
   * over with the same statements (scenario foreign), or Hudi runs every batch (scenario hudi). The
   * rows its matched clauses delete are gone, and Hudi and Iceberg readers read what a plain
   * Iceberg table given the same batches holds.
   */
  @ParameterizedTest
  @CsvSource({"SIMPLE,foreign", "RECORD_INDEX,foreign", "RECORD_INDEX,hudi"})
  void hudiSqlMergeBatchesAfterAnotherWritersBatchesMatchAPlainIcebergTable(
      String indexType, String scenario) throws Exception {
    String tableName = "sqlmerge_" + UUID.randomUUID().toString().replace("-", "_");
    String location = tempDir.resolve("ice").resolve("db").resolve(tableName).toString();
    String reference = "ice_path.db." + tableName + "_ref";
    String hudiTable = "default." + tableName + "_hudi";
    Map<String, String> options = hudiOptions(tableName, HoodieTableType.MERGE_ON_READ);
    options.put("hoodie.index.type", indexType);
    if (indexType.equals("RECORD_INDEX")) {
      options.put("hoodie.metadata.record.index.enable", "true");
    }
    // A nullable key, as a load from Parquet files gives: Spark SQL writes the key nullable.
    String initial =
        "SELECT if(id < 0, NULL, concat('k', id)) AS key, CAST(id AS DECIMAL(7,2)) AS small,"
            + " CAST(0 AS DECIMAL(12,2)) AS large FROM range(%d, %d)";
    for (int[] range : new int[][] {{0, 50}, {50, 100}}) {
      spark
          .sql(String.format(initial, range[0], range[1]))
          .write()
          .format("hudi")
          .options(options)
          .mode(range[0] == 0 ? SaveMode.Overwrite : SaveMode.Append)
          .save(location);
    }
    spark.sql(
        String.format(
            "CREATE TABLE %s USING iceberg TBLPROPERTIES ('format-version'='3') AS %s",
            reference, String.format(initial, 0, 100)));
    for (String table : new String[] {icebergName(tableName), reference}) {
      spark.sql(
          String.format(
              "ALTER TABLE %s SET TBLPROPERTIES ('write.delete.mode'='merge-on-read',"
                  + " 'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')",
              table));
    }
    // Write settings as table properties: the tests of this class share the Spark session.
    StringBuilder writeSettings = new StringBuilder();
    for (String key :
        new String[] {
          "hoodie.index.type",
          "hoodie.metadata.record.index.enable",
          MergeOnReadAssertions.UPDATES_AS_DELETES_AND_INSERTS,
          "hoodie.parquet.small.file.limit"
        }) {
      if (options.containsKey(key)) {
        writeSettings
            .append(writeSettings.length() == 0 ? "" : ", ")
            .append(String.format("'%s'='%s'", key, options.get(key)));
      }
    }
    spark.sql(
        String.format(
            "CREATE TABLE %s USING hudi LOCATION '%s' TBLPROPERTIES (%s)",
            hudiTable, location, writeSettings));
    String view = tableName + "_source";
    try {
      for (int batch = 1; batch <= 5; batch++) {
        String source =
            String.format(
                "SELECT key, small + %1$d AS small, large + %1$d AS large,"
                    + " pmod(hash(key, %1$d), 4) = 0 AS del FROM %2$s"
                    + " WHERE pmod(hash(key, %1$d), 3) = 0 UNION ALL"
                    + " SELECT concat('n%1$d_', id), CAST(id AS DECIMAL(7,2)),"
                    + " CAST(%1$d AS DECIMAL(12,2)), false FROM range(20)",
                batch, reference);
        spark.sql(String.format("CREATE OR REPLACE TEMP VIEW %s AS %s", view, source));
        spark.sql("CACHE TABLE " + view);
        // The first two batches come from the other writer, the rest from Hudi.
        String target =
            scenario.equals("foreign") && batch <= 2 ? icebergName(tableName) : hudiTable;
        for (String table : new String[] {target, reference}) {
          spark.sql("REFRESH TABLE " + table);
          spark.sql(
              String.format(
                  "MERGE INTO %s t USING %s s ON t.key = s.key"
                      + " WHEN MATCHED AND s.del THEN DELETE"
                      + " WHEN MATCHED THEN UPDATE SET t.small = s.small, t.large = s.large"
                      + " WHEN NOT MATCHED AND NOT s.del THEN INSERT (key, small, large)"
                      + " VALUES (s.key, s.small, s.large)",
                  table, view));
        }
        spark.sql("UNCACHE TABLE " + view);
        if (batch == 2 && scenario.equals("foreign")) {
          try (SparkRDDWriteClient<?> client =
              (SparkRDDWriteClient<?>)
                  DataSourceUtils.createHoodieClient(
                      JavaSparkContext.fromSparkContext(spark.sparkContext()),
                      new TableSchemaResolver(
                              HoodieTableMetaClient.builder()
                                  .setConf(
                                      HadoopFSUtils.getStorageConf(
                                          spark.sparkContext().hadoopConfiguration()))
                                  .setBasePath(location)
                                  .build())
                          .getTableSchema(false)
                          .toString(),
                      location,
                      tableName,
                      options)) {
            client.adoptExternalChanges();
          }
        }
        if (batch >= 2 || !scenario.equals("foreign")) {
          String expected = keyAndSmall(spark.table(reference));
          assertEquals(
              expected,
              keyAndSmall(spark.read().format("hudi").load(location)),
              "Hudi rows after batch " + batch);
        }
        if (batch >= 2 || !scenario.equals("foreign")) {
          String expected = keyAndSmall(spark.table(reference));
          assertEquals(
              expected,
              keyAndSmall(spark.read().format("iceberg").load(location)),
              "Iceberg rows after batch " + batch);
        }
      }
    } finally {
      spark.sql("DROP VIEW IF EXISTS " + view);
      spark.sql("DROP TABLE IF EXISTS " + hudiTable);
    }
  }

  private static String keyAndSmall(Dataset<Row> rows) {
    return rows.select("key", "small").orderBy("key").collectAsList().toString();
  }

  private static SparkRDDWriteClient<?> writeClient(String tableName, String location)
      throws Exception {
    return writeClient(tableName, location, HoodieTableType.COPY_ON_WRITE);
  }

  private static SparkRDDWriteClient<?> writeClient(
      String tableName, String location, HoodieTableType tableType) throws Exception {
    HoodieTableMetaClient metaClient =
        HoodieTableMetaClient.builder()
            .setConf(HadoopFSUtils.getStorageConf(spark.sparkContext().hadoopConfiguration()))
            .setBasePath(location)
            .build();
    String schema = new TableSchemaResolver(metaClient).getTableSchema(false).toString();
    return (SparkRDDWriteClient<?>)
        DataSourceUtils.createHoodieClient(
            JavaSparkContext.fromSparkContext(spark.sparkContext()),
            schema,
            location,
            tableName,
            hudiOptions(tableName, tableType));
  }

  private static TestJavaHudiTable newTable(String tableName, HoodieTableType tableType) {
    // A path-based Iceberg table keeps its metadata where a Hadoop catalog looks for it, so a Hudi
    // table under the catalog's warehouse is the catalog table db.<name> for Spark's Iceberg SQL.
    String location = tempDir.resolve("ice").resolve("db").resolve(tableName).toString();
    Properties settings = adopting();
    try (TestJavaHudiTable created =
        TestJavaHudiTable.forStandardSchemaAtBasePath(
            tableName, location, null, tableType, settings)) {
      HoodieTableMetaClient metaClient = created.getMetaClient();
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), settings);
    }
    return TestJavaHudiTable.forStandardSchemaAtBasePath(
        tableName, location, null, tableType, settings);
  }

  private static String icebergName(String tableName) {
    return "ice_path.db." + tableName;
  }

  private static void copyOnWriteDml(String basePath) {
    icebergTable(basePath)
        .updateProperties()
        .set(TableProperties.DELETE_MODE, "copy-on-write")
        .set(TableProperties.UPDATE_MODE, "copy-on-write")
        .set(TableProperties.MERGE_MODE, "copy-on-write")
        .commit();
  }

  /**
   * A Spark job that sets no Hudi concurrency setting writes the table while another Hudi write is
   * in progress, as a second job does next to an ingestion. The format's defaults give the job
   * optimistic concurrency control with a lock, so it leaves the other write alone and both commit;
   * a job that asks for a single writer instead rolls the other write back.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aSparkJobWithoutConcurrencySettingsLeavesAWriteInProgressAlone(boolean singleWriter) {
    String tableName = "defaults_" + UUID.randomUUID().toString().replace("-", "_");
    String location = tempDir.resolve("ice").resolve("db").resolve(tableName).toString();
    Properties settings = adopting();
    // Every writer of a table has to agree on the metadata table; both jobs here go without it.
    settings.setProperty(HoodieMetadataConfig.ENABLE.key(), "false");
    try (TestJavaHudiTable created =
        TestJavaHudiTable.forStandardSchemaAtBasePath(
            tableName, location, null, HoodieTableType.COPY_ON_WRITE, settings)) {
      HoodieTableMetaClient metaClient = created.getMetaClient();
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), settings);
    }
    try (TestJavaHudiTable table =
        TestJavaHudiTable.forStandardSchemaAtBasePath(
            tableName, location, null, HoodieTableType.COPY_ON_WRITE, settings)) {
      String basePath = table.getBasePath();
      table.insertRecords(10, true);
      String instantOfOtherWrite = table.startCommit();

      Dataset<Row> current = spark.read().format("hudi").load(basePath);
      for (String column : current.columns()) {
        if (column.startsWith("_hoodie_")
            || column.equals(MetadataColumns.ROW_ID.name())
            || column.equals(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name())) {
          current = current.drop(column);
        }
      }
      DataFrameWriter<Row> write =
          current
              .limit(2)
              .withColumn("string_field", functions.lit("by spark"))
              .write()
              .format("hudi")
              .option(HoodieWriteConfig.TBL_NAME.key(), tableName)
              .option(HoodieMetadataConfig.ENABLE.key(), "false")
              // At the table's version, since an upgrade first rolls back every pending write.
              .option(
                  HoodieWriteConfig.WRITE_TABLE_VERSION.key(),
                  String.valueOf(
                      table.getMetaClient().getTableConfig().getTableVersion().versionCode()))
              // Spark reads the standard schema's millisecond timestamps as microseconds.
              .option(
                  "hoodie.write.timestamp.logical.type.overrides",
                  "timestamp_millis_nullable_field:timestamp-millis,"
                      + "timestamp_local_millis_nullable_field:local-timestamp-millis")
              .mode(SaveMode.Append);
      if (singleWriter) {
        write = write.option(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(), "single_writer");
      }
      write.save(basePath);

      List<HoodieRecord<HoodieAvroPayload>> inserts = table.generateRecords(5);
      if (singleWriter) {
        assertThrows(
            Throwable.class,
            () -> table.insertRecordsWithCommitAlreadyStarted(inserts, instantOfOtherWrite, true));
        return;
      }
      table.insertRecordsWithCommitAlreadyStarted(inserts, instantOfOtherWrite, true);
      assertIcebergMatchesHudi(spark, basePath);
      assertEquals(15, rowCount(icebergTable(basePath)));
      assertEquals(
          2, spark.read().format("hudi").load(basePath).where("string_field = 'by spark'").count());
      assertNothingPending(reconstructedTimeline(basePath));
    }
  }
}
