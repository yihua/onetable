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

import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

import lombok.extern.log4j.Log4j2;

import org.apache.hudi.common.HoodieTableFormat;
import org.apache.hudi.common.config.LockConfiguration;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;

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
 * {@code refuse}, the default, it refuses to write while one is in the table's history, see {@link
 * org.apache.xtable.timeline.IcebergForeignSnapshots}. With {@code adopt} the table is written by
 * several writers at once, so the write requires the settings under which the publish holds Hudi's
 * lock and Iceberg's own retries only ever meet commits of other writers.
 */
@Log4j2
public final class IcebergForeignWrites {
  /** A table config, so that the reconstructed timeline and every writer of the table agree. */
  static final String MODE = IcebergFormatConfig.PREFIX + "foreign-writes";

  enum Mode {
    REFUSE,
    ADOPT
  }

  private IcebergForeignWrites() {}

  /** Whether the table adopts the changes other writers make, see the class description. */
  public static boolean adopts(Properties tableConfig) {
    return mode(tableConfig) == Mode.ADOPT;
  }

  static Mode mode(Properties tableConfig) {
    String value = tableConfig.getProperty(MODE, Mode.REFUSE.name());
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
   * @throws IllegalStateException when the write does not run under optimistic concurrency control
   *     with a lock provider and lazy cleaning of failed writes, or when Iceberg may retry a commit
   *     for longer than another Hudi writer waits for the lock the commit holds
   */
  static void requireConcurrentWriteSettings(
      HoodieTableMetaClient metaClient, TypedProperties writeProps, Table table) {
    String tableName = metaClient.getTableConfig().getTableName();
    WriteConcurrencyMode concurrencyMode =
        WriteConcurrencyMode.valueOf(
            writeProps
                .getString(
                    HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(),
                    WriteConcurrencyMode.SINGLE_WRITER.name())
                .toUpperCase(Locale.ROOT));
    if (!concurrencyMode.supportsMultiWriter()) {
      throw refusal(
          tableName,
          String.format(
              "%s is %s; set it to %s",
              HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(),
              concurrencyMode,
              WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL));
    }
    if (writeProps.getString(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(), "").isEmpty()) {
      throw refusal(
          tableName,
          String.format(
              "no lock provider is set in %s", HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key()));
    }
    String failedWritesPolicy =
        writeProps.getString(HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key(), null);
    if (failedWritesPolicy != null
        && HoodieFailedWritesCleaningPolicy.valueOf(failedWritesPolicy.toUpperCase(Locale.ROOT))
            != HoodieFailedWritesCleaningPolicy.LAZY) {
      throw refusal(
          tableName,
          String.format(
              "%s is %s; set it to %s",
              HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key(),
              failedWritesPolicy,
              HoodieFailedWritesCleaningPolicy.LAZY));
    }
    if (table != null) {
      long lockWait =
          writeProps.getLong(
              LockConfiguration.LOCK_ACQUIRE_WAIT_TIMEOUT_MS_PROP_KEY,
              LockConfiguration.DEFAULT_LOCK_ACQUIRE_WAIT_TIMEOUT_MS);
      String configured = table.properties().get(TableProperties.COMMIT_TOTAL_RETRY_TIME_MS);
      if (configured == null) {
        // Iceberg's default retries for longer than any lock wait; that only delays other Hudi
        // writers, which then fail to get the lock and retry, so it is not refused.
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
        throw refusal(
            tableName,
            String.format(
                "Iceberg retries a commit for up to %d ms (table property %s) while it holds Hudi's"
                    + " lock, at least as long as another Hudi writer waits for the lock (%d ms,"
                    + " %s); lower the Iceberg property or raise the lock wait",
                retryTimeout,
                TableProperties.COMMIT_TOTAL_RETRY_TIME_MS,
                lockWait,
                LockConfiguration.LOCK_ACQUIRE_WAIT_TIMEOUT_MS_PROP_KEY));
      }
    }
  }

  private static IllegalStateException refusal(String tableName, String reason) {
    return new IllegalStateException(
        String.format(
            "Table %s is written by several writers (%s=adopt), which needs optimistic concurrency"
                + " control with a lock provider and lazy cleaning of failed writes, but %s",
            tableName, MODE, reason));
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
