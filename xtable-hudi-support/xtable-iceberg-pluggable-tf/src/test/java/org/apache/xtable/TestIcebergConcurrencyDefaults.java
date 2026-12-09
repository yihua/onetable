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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.Map;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider;
import org.apache.hudi.client.transaction.lock.StorageBasedLockProvider;
import org.apache.hudi.common.config.LockConfiguration;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;

class TestIcebergConcurrencyDefaults {

  private static TypedProperties writeProps(String basePath) {
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieWriteConfig.BASE_PATH.key(), basePath);
    return props;
  }

  @ParameterizedTest
  @CsvSource({
    "s3://bucket/db/t, true",
    "s3a://bucket/db/t, true",
    "gs://bucket/db/t, true",
    "abfss://container@account.dfs.core.windows.net/db/t, true",
    "file:/tmp/db/t, false",
    "/tmp/db/t, false",
    "hdfs://namenode/db/t, false"
  })
  void defaultsToOptimisticConcurrencyWithALockOnTheTablesStorage(
      String basePath, boolean objectStore) {
    Map<String, String> defaults =
        IcebergConcurrencyDefaults.writeConfigDefaults(writeProps(basePath));
    assertEquals(
        "OPTIMISTIC_CONCURRENCY_CONTROL",
        defaults.get(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key()));
    assertEquals(
        (objectStore ? StorageBasedLockProvider.class : FileSystemBasedLockProvider.class)
            .getName(),
        defaults.get(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key()));
    assertEquals(
        objectStore ? null : "10", defaults.get(LockConfiguration.FILESYSTEM_LOCK_EXPIRE_PROP_KEY));
  }

  @ParameterizedTest
  @ValueSource(strings = {"unknownfs://host/db/t", "s3://bucket/db/t"})
  void noConcurrencyDefaultsOnUnknownStorageOrWhenTheWriterSetsALock(String basePath) {
    TypedProperties props = writeProps(basePath);
    if (basePath.startsWith("s3")) {
      props.setProperty(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(), "some.Lock");
    }
    Map<String, String> defaults = IcebergConcurrencyDefaults.writeConfigDefaults(props);
    assertFalse(defaults.containsKey(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key()));
    assertFalse(defaults.containsKey(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key()));
    assertFalse(defaults.containsKey(LockConfiguration.FILESYSTEM_LOCK_EXPIRE_PROP_KEY));
  }

  @ParameterizedTest
  @ValueSource(strings = {"unknownfs://host/db/t", "s3://bucket/db/t", "/tmp/db/t"})
  void updatesOfFileGroupsPendingClusteringRollTheClusteringBack(String basePath) {
    TypedProperties props = writeProps(basePath);
    props.setProperty(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(), "some.Lock");
    Map<String, String> defaults = IcebergConcurrencyDefaults.writeConfigDefaults(props);
    assertEquals(
        "org.apache.hudi.client.clustering.update.strategy.SparkAllowUpdateStrategy",
        defaults.get(HoodieClusteringConfig.UPDATES_STRATEGY.key()));
    assertEquals(
        "true", defaults.get(HoodieClusteringConfig.ROLLBACK_PENDING_CLUSTERING_ON_CONFLICT.key()));
  }
}
