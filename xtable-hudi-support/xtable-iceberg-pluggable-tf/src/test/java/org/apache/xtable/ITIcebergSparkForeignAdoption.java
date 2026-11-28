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
import static org.apache.xtable.ITIcebergConcurrentWriters.rowCount;
import static org.apache.xtable.IcebergTableAssertions.assertNothingPending;
import static org.apache.xtable.IcebergTableAssertions.icebergTable;
import static org.apache.xtable.IcebergTableAssertions.reconstructedTimeline;
import static org.apache.xtable.MergeOnReadAssertions.assertIcebergMatchesHudi;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;

import org.apache.iceberg.Snapshot;

import org.apache.xtable.timeline.IcebergForeignSnapshots;

/**
 * The Spark write client adopts the changes of other Iceberg writers by reading the plan's splits
 * on its executors: a deletion vector on Hudi rows and an append of a copy of those rows, adopted
 * by the next Hudi write, leave Hudi and Iceberg readers with the same rows.
 */
class ITIcebergSparkForeignAdoption {
  @TempDir public static Path tempDir;

  private static SparkSession spark;
  private static JavaSparkContext jsc;

  @BeforeAll
  static void setupOnce() {
    spark = MergeOnReadAssertions.sparkSession(tempDir);
    jsc = JavaSparkContext.fromSparkContext(spark.sparkContext());
  }

  @AfterAll
  static void teardown() {
    if (spark != null) {
      spark.stop();
    }
  }

  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void foreignDeletesAndAppendsAreAdoptedOnTheExecutors(HoodieTableType tableType) {
    Properties settings = MergeOnReadAssertions.deletionVectorTable(8);
    settings.setProperty(IcebergFormatConfig.FORMAT_VERSION, "3");
    settings.setProperty(IcebergForeignWrites.MODE, "adopt");
    settings.setProperty("hoodie.parquet.small.file.limit", "0");
    String tableName = "spark_adoption_" + UUID.randomUUID().toString().replace("-", "_");
    try (TestSparkHudiTable created =
        TestSparkHudiTable.forStandardSchema(tableName, tempDir, jsc, null, tableType, settings)) {
      HoodieTableMetaClient metaClient = created.getMetaClient();
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), settings);
    }
    try (TestSparkHudiTable table =
        TestSparkHudiTable.forStandardSchema(tableName, tempDir, jsc, null, tableType, settings)) {
      String basePath = table.getBasePath();
      List<HoodieRecord<HoodieAvroPayload>> first = table.insertRecords(20, true);
      table.insertRecords(20, true);
      List<String> baseFiles = table.getAllLatestBaseFilePaths();
      assertEquals(2, baseFiles.size());
      long delete = commitForeignDelete(icebergTable(basePath), baseFiles.get(0), null, 0, 1, 2);
      long append = commitForeignAppendOfACopy(icebergTable(basePath), baseFiles.get(1));

      table.upsertRecords(first.subList(10, 12), true);

      assertIcebergMatchesHudi(spark, basePath);
      assertEquals(37, rowCount(icebergTable(basePath)));
      boolean adoptedBoth = false;
      for (Snapshot snapshot : icebergTable(basePath).snapshots()) {
        String adopted = snapshot.summary().get(IcebergForeignSnapshots.ADOPTED_SNAPSHOTS);
        adoptedBoth |=
            adopted != null
                && IcebergForeignSnapshots.parseAdoptedSnapshots(adopted).keySet().contains(delete)
                && IcebergForeignSnapshots.parseAdoptedSnapshots(adopted).keySet().contains(append);
      }
      assertTrue(adoptedBoth, "one adoption commit must adopt both foreign snapshots");
      assertNothingPending(reconstructedTimeline(basePath));
    }
  }
}
