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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider;
import org.apache.hudi.client.transaction.lock.StorageBasedLockProvider;
import org.apache.hudi.common.config.LockConfiguration;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StorageSchemes;

/**
 * The Hudi write settings of a table other Iceberg writers share. Each Hudi write adopts the
 * changes of other writers before it starts, see {@link IcebergForeignAdoption}, and its publish
 * fails on a conflicting change of another writer it has not adopted, see {@link
 * org.apache.xtable.iceberg.ConcurrentForeignCommits}; neither needs a Hudi setting. Several Hudi
 * writers need optimistic concurrency control and a lock, which these defaults give them.
 */
final class IcebergConcurrencyDefaults {
  private static final int FILE_SYSTEM_LOCK_EXPIRY_MINUTES = 10;

  private static final Set<String> OBJECT_STORE_SCHEMES =
      new HashSet<>(Arrays.asList("s3", "s3a", "gs", "abfs", "abfss", "wasb", "wasbs"));

  private IcebergConcurrencyDefaults() {}

  /**
   * The concurrency settings a Hudi writer takes when it sets none, so that several Hudi jobs, such
   * as an ingestion and a job running table services, write one table without any Hudi setting:
   * optimistic concurrency control, which also makes Hudi clean failed writes lazily, with a lock
   * on the table's own storage. On object stores that is Hudi's lock on conditional writes, on file
   * systems with atomic creation a lock file that expires after {@value
   * #FILE_SYSTEM_LOCK_EXPIRY_MINUTES} minutes, so that a writer that dies holding it blocks the
   * table only that long. A table on any other storage gets no defaults and keeps Hudi's own.
   */
  static Map<String, String> writeConfigDefaults(TypedProperties writeProps) {
    if (writeProps.containsKey(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key())) {
      return Collections.emptyMap();
    }
    String basePath = writeProps.getString(HoodieWriteConfig.BASE_PATH.key(), "");
    String scheme = new StoragePath(basePath).toUri().getScheme();
    scheme = scheme == null ? "file" : scheme.toLowerCase(Locale.ROOT);
    Map<String, String> defaults = new HashMap<>();
    if (OBJECT_STORE_SCHEMES.contains(scheme)) {
      defaults.put(
          HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(),
          StorageBasedLockProvider.class.getName());
    } else if (StorageSchemes.isSchemeSupported(scheme)
        && StorageSchemes.isAtomicCreationSupported(scheme)) {
      defaults.put(
          HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(),
          FileSystemBasedLockProvider.class.getName());
      defaults.put(
          LockConfiguration.FILESYSTEM_LOCK_EXPIRE_PROP_KEY,
          String.valueOf(FILE_SYSTEM_LOCK_EXPIRY_MINUTES));
    } else {
      return Collections.emptyMap();
    }
    defaults.put(
        HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(),
        WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL.name());
    return defaults;
  }
}
