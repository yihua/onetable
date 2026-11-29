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
import java.util.Properties;
import java.util.Set;

import lombok.extern.log4j.Log4j2;

import org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider;
import org.apache.hudi.client.transaction.lock.StorageBasedLockProvider;
import org.apache.hudi.common.HoodieTableFormat;
import org.apache.hudi.common.config.LockConfiguration;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StorageSchemes;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;

/**
 * How a Hudi write relates to the commits other Iceberg writers make to the same table through the
 * catalog. Each write starts from the Iceberg snapshot current at its start, which it records in
 * its commit metadata, so that its publish fails on a conflicting commit of another writer since
 * then; see {@link IcebergTableFormat#BASE_SNAPSHOT_ID}.
 *
 * <p>{@value #MODE} selects what a Hudi write does with the data changes of other writers. With
 * {@code adopt}, the default, the write first adopts them as a Hudi commit, see {@link
 * IcebergForeignAdoption}, and a pending one blocks nothing. With {@code refuse} it refuses to
 * write while one is in the table's history, see {@link
 * org.apache.xtable.timeline.IcebergForeignSnapshots}. Neither needs any Hudi setting beyond what a
 * single writer has: a single Hudi writer adopts and writes one after the other, so Iceberg's
 * retries of its commits only meet commits of other writers, and several Hudi writers already need
 * optimistic concurrency control and a lock provider, which Hudi itself requires.
 */
@Log4j2
public final class IcebergForeignWrites {
  /** A table config, so that the reconstructed timeline and every writer of the table agree. */
  static final String MODE = IcebergFormatConfig.PREFIX + "foreign-writes";

  enum Mode {
    REFUSE,
    ADOPT
  }

  private static final int FILE_SYSTEM_LOCK_EXPIRY_MINUTES = 10;

  private static final Set<String> OBJECT_STORE_SCHEMES =
      new HashSet<>(Arrays.asList("s3", "s3a", "gs", "abfs", "abfss", "wasb", "wasbs"));

  private IcebergForeignWrites() {}

  /** Whether the table adopts the changes other writers make, see the class description. */
  public static boolean adopts(Properties tableConfig) {
    return mode(tableConfig) == Mode.ADOPT;
  }

  static Mode mode(Properties tableConfig) {
    String value = tableConfig.getProperty(MODE, Mode.ADOPT.name());
    try {
      return Mode.valueOf(value.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          String.format("%s must be refuse or adopt, but is %s", MODE, value), e);
    }
  }

  /** The base state of a write that starts on the table as it is now. */
  static HoodieTableFormat.ExternalChanges baseState(Table table) {
    Snapshot current = table == null ? null : table.currentSnapshot();
    Map<String, String> state =
        current == null
            ? Collections.emptyMap()
            : Collections.singletonMap(
                IcebergTableFormat.BASE_SNAPSHOT_ID, String.valueOf(current.snapshotId()));
    return new BaseState(state);
  }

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

  /**
   * With several Hudi writers, whose publishes hold Hudi's lock while Iceberg retries their
   * commits, warns when Iceberg may retry for longer than another Hudi writer waits for the lock,
   * and refuses when the table sets it so. That only delays other Hudi writers, which then fail to
   * get the lock and retry; a single writer needs nothing.
   *
   * @throws IllegalStateException when the table sets an Iceberg retry timeout at or above the lock
   *     wait
   */
  static void checkConcurrentWriteSettings(
      HoodieTableMetaClient metaClient, TypedProperties writeProps, Table table) {
    WriteConcurrencyMode concurrencyMode =
        WriteConcurrencyMode.valueOf(
            writeProps
                .getString(
                    HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(),
                    WriteConcurrencyMode.SINGLE_WRITER.name())
                .toUpperCase(Locale.ROOT));
    if (!concurrencyMode.supportsMultiWriter() || table == null) {
      return;
    }
    long lockWait =
        writeProps.getLong(
            LockConfiguration.LOCK_ACQUIRE_WAIT_TIMEOUT_MS_PROP_KEY,
            LockConfiguration.DEFAULT_LOCK_ACQUIRE_WAIT_TIMEOUT_MS);
    String configured = table.properties().get(TableProperties.COMMIT_TOTAL_RETRY_TIME_MS);
    if (configured == null) {
      log.warn(
          "Iceberg table {} does not set {}, so a Hudi publish may hold the lock for up to {} ms"
              + " while Iceberg retries, longer than another Hudi writer waits for it ({} ms)",
          table.name(),
          TableProperties.COMMIT_TOTAL_RETRY_TIME_MS,
          TableProperties.COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT,
          lockWait);
      return;
    }
    long retryTimeout = Long.parseLong(configured.trim());
    if (retryTimeout >= lockWait) {
      throw new IllegalStateException(
          String.format(
              "Iceberg table %s retries a commit for up to %d ms (table property %s) while the"
                  + " commit holds Hudi's lock, at least as long as another Hudi writer waits for"
                  + " the lock (%d ms, %s); lower the Iceberg property or raise the lock wait",
              metaClient.getTableConfig().getTableName(),
              retryTimeout,
              TableProperties.COMMIT_TOTAL_RETRY_TIME_MS,
              lockWait,
              LockConfiguration.LOCK_ACQUIRE_WAIT_TIMEOUT_MS_PROP_KEY));
    }
  }

  private static final class BaseState implements HoodieTableFormat.ExternalChanges {
    private final Map<String, String> state;

    BaseState(Map<String, String> state) {
      this.state = state;
    }

    @Override
    public Map<String, String> getBaseState() {
      return state;
    }
  }
}
