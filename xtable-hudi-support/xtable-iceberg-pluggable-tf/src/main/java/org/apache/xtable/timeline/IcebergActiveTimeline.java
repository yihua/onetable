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
 
package org.apache.xtable.timeline;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import lombok.extern.log4j.Log4j2;

import org.apache.hadoop.conf.Configuration;

import org.apache.hudi.avro.model.HoodieRestorePlan;
import org.apache.hudi.avro.model.HoodieRollbackPlan;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.InstantComparison;
import org.apache.hudi.common.table.timeline.versioning.v2.ActiveTimelineV2;
import org.apache.hudi.common.table.timeline.versioning.v2.InstantComparatorV2;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.storage.StoragePath;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;

import org.apache.xtable.IcebergForeignWrites;
import org.apache.xtable.IcebergFormatConfig;
import org.apache.xtable.iceberg.IcebergTableManager;

/**
 * The Hudi active timeline reconstructed from the Iceberg table: an instant counts as completed
 * only when a snapshot in the current snapshot's ancestry records it, so a rolled-back snapshot
 * that is still retained in table metadata cannot resurface its instant as completed.
 *
 * <p>Snapshots committed by another Iceberg writer record no instant, see {@link
 * IcebergForeignSnapshots}. One that changes no data is left out. One that changes data or delete
 * files shows as a completed commit that writes no file, at an instant time derived from the
 * snapshot, or recorded by the Hudi commit that adopted the change. While one is not adopted, no
 * instant file other than the adoption's is written, so a write fails before it touches data. Reads
 * go on, and do not see the change until it is adopted.
 */
@Log4j2
public class IcebergActiveTimeline extends ActiveTimelineV2 {
  /** Extra metadata of the commit that stands for a foreign snapshot: the snapshot's id. */
  public static final String FOREIGN_SNAPSHOT_ID = "xtable.foreign-snapshot-id";

  /** The actions that write data files and so publish a snapshot of their own. */
  private static final Set<String> COMMIT_ACTIONS =
      new HashSet<>(
          Arrays.asList(
              HoodieTimeline.COMMIT_ACTION,
              HoodieTimeline.DELTA_COMMIT_ACTION,
              HoodieTimeline.REPLACE_COMMIT_ACTION,
              HoodieTimeline.CLUSTERING_ACTION));

  /**
   * Keys of the completed commits reported as history although no retained snapshot records them,
   * because their snapshots were expired. Assigned while the instants are loaded, which the
   * constructors run before any field initializer would.
   */
  private Set<String> expiredHistoryKeys;

  /**
   * The id of the foreign snapshot each completed commit without files stands for, by instant key.
   * Assigned while the instants are loaded, like {@link #expiredHistoryKeys}.
   */
  private Map<String, Long> foreignSnapshotIds;

  public IcebergActiveTimeline(
      HoodieTableMetaClient metaClient,
      Set<String> includedExtensions,
      boolean applyLayoutFilters) {
    this.setInstants(getInstantsFromFileSystem(metaClient, includedExtensions, applyLayoutFilters));
    this.metaClient = metaClient;
  }

  public IcebergActiveTimeline(HoodieTableMetaClient metaClient) {
    this(metaClient, Collections.unmodifiableSet(VALID_EXTENSIONS_IN_ACTIVE_TIMELINE), true);
  }

  public IcebergActiveTimeline(HoodieTableMetaClient metaClient, boolean applyLayoutFilters) {
    this(
        metaClient,
        Collections.unmodifiableSet(VALID_EXTENSIONS_IN_ACTIVE_TIMELINE),
        applyLayoutFilters);
  }

  public IcebergActiveTimeline() {}

  @Override
  public HoodieActiveTimeline reload() {
    return new IcebergActiveTimeline(metaClient);
  }

  /**
   * Refuses a restore before its plan is written, so a refused restore leaves no pending instant
   * that would block the next write.
   */
  @Override
  public void saveToRestoreRequested(HoodieInstant instant, HoodieRestorePlan metadata) {
    throw restoreNotSupported(metaClient.getTableConfig());
  }

  /**
   * A commit whose snapshot has been expired is reported completed, and Hudi permits rolling back
   * its latest commit, but without the snapshot Iceberg no longer knows which files the commit
   * added or superseded, so the rollback would leave deleted files referenced and the previous
   * versions missing. It is refused before its plan is written, so no pending rollback is left
   * behind.
   */
  @Override
  public void saveToRollbackRequested(HoodieInstant instant, HoodieRollbackPlan metadata) {
    refuseRollbackOfAPublishedInstant(metadata);
    if (expiredHistoryKeys != null && metadata.getInstantToRollback() != null) {
      String key =
          metadata.getInstantToRollback().getCommitTime()
              + "."
              + metadata.getInstantToRollback().getAction();
      if (expiredHistoryKeys.contains(key)) {
        throw new UnsupportedOperationException(
            String.format(
                "The Iceberg snapshot of instant %s has been expired, so table %s cannot roll it"
                    + " back: Iceberg no longer records which files the instant added or replaced",
                metadata.getInstantToRollback().getCommitTime(),
                metaClient.getTableConfig().getTableName()));
      }
    }
    super.saveToRollbackRequested(instant, metadata);
  }

  /**
   * An instant this timeline reports pending, because no snapshot recorded it when the timeline was
   * loaded, can have been published since: its writer was slow, or its Iceberg commit failed with
   * an unknown outcome and in fact landed. Rolling it back would delete the files of a commit
   * Iceberg readers already see, so the rollback is refused before its plan is written.
   */
  private void refuseRollbackOfAPublishedInstant(HoodieRollbackPlan metadata) {
    if (metaClient == null || metadata.getInstantToRollback() == null) {
      return;
    }
    String commitTime = metadata.getInstantToRollback().getCommitTime();
    String action = metadata.getInstantToRollback().getAction();
    boolean completedHere =
        getInstantsAsStream()
            .anyMatch(
                i ->
                    i.isCompleted()
                        && i.requestedTime().equals(commitTime)
                        && i.getAction().equals(action));
    if (completedHere) {
      return;
    }
    IcebergTableManager icebergTableManager =
        IcebergTableManager.of((Configuration) metaClient.getStorageConf().unwrap());
    IcebergFormatConfig formatConfig = IcebergFormatConfig.of(metaClient);
    if (!formatConfig.tableExists(icebergTableManager, metaClient)) {
      return;
    }
    Table icebergTable = formatConfig.getTable(icebergTableManager, metaClient);
    for (Snapshot snapshot : IcebergSnapshotInstants.recordedAncestorsOldestFirst(icebergTable)) {
      HoodieInstant recorded =
          IcebergSnapshotInstants.recordedInstant(snapshot, metaClient.getInstantGenerator());
      // A compaction or clustering shows as pending under its own action and is recorded under
      // the action it completes as, so only the time identifies it; a savepoint shares its
      // commit's time and is not what a rollback undoes.
      if (recorded.requestedTime().equals(commitTime)
          && !HoodieTimeline.SAVEPOINT_ACTION.equals(recorded.getAction())) {
        throw new IllegalStateException(
            String.format(
                "Instant %s of table %s is recorded by Iceberg snapshot %d, so it completed after"
                    + " this writer loaded the timeline; it is not rolled back. Reload the table"
                    + " and retry",
                commitTime, metaClient.getTableConfig().getTableName(), snapshot.snapshotId()));
      }
    }
  }

  /**
   * Every new instant, and every plan, is written through here, so a write refused because of a
   * foreign snapshot fails before it rolls anything back or writes any data file. The Iceberg table
   * is checked as it is now rather than as it was when the instants were loaded, since a writer can
   * hold a timeline loaded before the foreign snapshot was committed.
   */
  @Override
  public <T> void createFileInMetaPath(
      String filename, Option<T> metadata, boolean allowOverwrite) {
    refuseWritesAfterForeignDataChange(metaClient);
    super.createFileInMetaPath(filename, metadata, allowOverwrite);
  }

  @Override
  protected <T> void transitionPendingState(
      HoodieInstant fromInstant,
      HoodieInstant toInstant,
      Option<T> metadata,
      boolean allowRedundantTransitions) {
    refuseWritesAfterForeignDataChange(metaClient);
    super.transitionPendingState(fromInstant, toInstant, metadata, allowRedundantTransitions);
  }

  /**
   * A foreign snapshot committed while the instant was being written is refused here, before Hudi
   * completes the instant and its hook publishes it on top of that snapshot. The instant stays
   * pending, and is rolled back as a failed write once the table is recovered.
   */
  @Override
  protected <T> String createCompleteFileInMetaPath(
      boolean shouldLock, HoodieInstant instant, Option<T> metadata) {
    refuseWritesAfterForeignDataChange(metaClient);
    return super.createCompleteFileInMetaPath(shouldLock, instant, metadata);
  }

  /** The instant time of each foreign snapshot that changes data, by snapshot id. */
  public Map<Long, String> foreignSnapshotInstantTimes() {
    Map<Long, String> times = new LinkedHashMap<>();
    if (foreignSnapshotIds != null) {
      foreignSnapshotIds.forEach((key, id) -> times.put(id, key.substring(0, key.indexOf('.'))));
    }
    return times;
  }

  /** A commit that stands for a foreign snapshot has no file; it reads as one that wrote none. */
  @Override
  public Option<byte[]> getInstantDetails(HoodieInstant instant) {
    Long snapshotId = foreignSnapshotId(instant);
    return snapshotId == null
        ? super.getInstantDetails(instant)
        : Option.of(foreignSnapshotCommitMetadata(instant, snapshotId));
  }

  @Override
  public InputStream getContentStream(HoodieInstant instant) {
    Long snapshotId = foreignSnapshotId(instant);
    return snapshotId == null
        ? super.getContentStream(instant)
        : new ByteArrayInputStream(foreignSnapshotCommitMetadata(instant, snapshotId));
  }

  @Override
  public boolean isEmpty(HoodieInstant instant) {
    return foreignSnapshotId(instant) == null && super.isEmpty(instant);
  }

  private String schemaOfLatestHudiCommitBefore(HoodieInstant instant) {
    List<HoodieInstant> commits = getCommitsTimeline().filterCompletedInstants().getInstants();
    for (int i = commits.size() - 1; i >= 0; i--) {
      HoodieInstant commit = commits.get(i);
      if (commit.requestedTime().compareTo(instant.requestedTime()) >= 0
          || foreignSnapshotId(commit) != null) {
        continue;
      }
      try {
        String schema = readCommitMetadata(commit).getMetadata(HoodieCommitMetadata.SCHEMA_KEY);
        if (schema != null && !schema.isEmpty()) {
          return schema;
        }
      } catch (IOException e) {
        throw new HoodieIOException("Unable to read the commit metadata of " + commit, e);
      }
    }
    return null;
  }

  /** Whether the instant stands for a snapshot of another writer rather than a Hudi commit. */
  public boolean isForeignSnapshotInstant(HoodieInstant instant) {
    return foreignSnapshotId(instant) != null;
  }

  private Long foreignSnapshotId(HoodieInstant instant) {
    return foreignSnapshotIds == null || !instant.isCompleted()
        ? null
        : foreignSnapshotIds.get(instantKey(instant));
  }

  /**
   * An empty commit that carries the schema of the latest Hudi commit before it, so that resolving
   * the table's schema from the timeline never falls back to reading a data file.
   */
  private byte[] foreignSnapshotCommitMetadata(HoodieInstant instant, long snapshotId) {
    HoodieCommitMetadata commitMetadata = new HoodieCommitMetadata();
    commitMetadata.setOperationType(WriteOperationType.UNKNOWN);
    commitMetadata.addMetadata(FOREIGN_SNAPSHOT_ID, String.valueOf(snapshotId));
    String schema = schemaOfLatestHudiCommitBefore(instant);
    if (schema != null) {
      commitMetadata.addMetadata(HoodieCommitMetadata.SCHEMA_KEY, schema);
    }
    try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
      metaClient.getCommitMetadataSerDe().getInstantWriter(commitMetadata).get().writeToStream(out);
      return out.toByteArray();
    } catch (IOException e) {
      throw new HoodieIOException(
          "Unable to serialize the commit of foreign snapshot " + snapshotId, e);
    }
  }

  private static void refuseWritesAfterForeignDataChange(HoodieTableMetaClient metaClient) {
    Optional<String> refusal = currentForeignDataChange(metaClient);
    if (refusal.isPresent()) {
      throw new IllegalStateException(refusal.get());
    }
  }

  private static Optional<String> currentForeignDataChange(HoodieTableMetaClient metaClient) {
    if (metaClient == null) {
      return Optional.empty();
    }
    IcebergTableManager icebergTableManager =
        IcebergTableManager.of((Configuration) metaClient.getStorageConf().unwrap());
    IcebergFormatConfig formatConfig = IcebergFormatConfig.of(metaClient);
    if (!formatConfig.tableExists(icebergTableManager, metaClient)) {
      return Optional.empty();
    }
    return IcebergForeignSnapshots.writeRefusal(
        formatConfig.getTable(icebergTableManager, metaClient),
        IcebergForeignWrites.adopts(metaClient.getTableConfig().getProps()));
  }

  /** A restore left pending by a native writer is refused before it schedules any rollback. */
  @Override
  public HoodieInstant transitionRestoreRequestedToInflight(HoodieInstant requestedInstant) {
    throw restoreNotSupported(metaClient.getTableConfig());
  }

  /**
   * Restore is not represented in Iceberg yet. Hudi runs the rollbacks of a restore with timeline
   * publishing skipped, so no snapshot would record the files a restore deletes, and the restore
   * instant itself would be reported as pending forever.
   *
   * <p>A restore that is already pending when this fires was scheduled by a writer that loaded the
   * table without this format on its classpath: Hudi then falls back to the native format without a
   * warning. The message says so, since that writer's commits never reach Iceberg either, and the
   * pending restore and rollback instants have to be removed by hand.
   */
  public static UnsupportedOperationException restoreNotSupported(HoodieTableConfig tableConfig) {
    return new UnsupportedOperationException(
        String.format(
            "The Iceberg table format does not support restore yet, so table %s cannot be"
                + " restored. A restore that is already pending was scheduled by a writer that"
                + " loaded the table without the Iceberg table format on its classpath, in which"
                + " case Hudi silently used the native format; remove the pending restore and"
                + " rollback instants from the timeline by hand before writing again",
            tableConfig.getTableName()));
  }

  /**
   * Requested time alone does not identify an instant: savepointing a commit produces a savepoint
   * instant at that commit's own requested time, so the action has to be part of the key or the two
   * collide and one is dropped from the reconstructed timeline.
   */
  static String instantKey(HoodieInstant instant) {
    return instant.requestedTime() + "." + instant.getAction();
  }

  protected List<HoodieInstant> getInstantsFromFileSystem(
      HoodieTableMetaClient metaClient,
      Set<String> includedExtensions,
      boolean applyLayoutFilters) {
    List<HoodieInstant> instantsFromHoodieTimeline =
        super.getInstantsFromFileSystem(metaClient, includedExtensions, applyLayoutFilters);
    IcebergTableManager icebergTableManager =
        IcebergTableManager.of((Configuration) metaClient.getStorageConf().unwrap());
    IcebergFormatConfig formatConfig = IcebergFormatConfig.of(metaClient);
    if (!formatConfig.tableExists(icebergTableManager, metaClient)) {
      return instantsBeforeTheFirstSnapshot(
          metaClient.getTableConfig().getTableName(),
          metaClient.getBasePath(),
          instantsFromHoodieTimeline,
          instant -> hasMarkers(metaClient, instant));
    }
    Table icebergTable = formatConfig.getTable(icebergTableManager, metaClient);
    List<Snapshot> allAncestors = IcebergSnapshotInstants.ancestorsOldestFirst(icebergTable);
    // Reads go on past a foreign snapshot that changes data, without its change; writes are
    // refused as they write their first instant file.
    IcebergForeignSnapshots.State foreignState =
        IcebergForeignSnapshots.state(icebergTable, allAncestors);
    foreignState.refusal().ifPresent(log::warn);
    // Snapshots another Iceberg writer committed record no instant, so they are left out.
    List<Snapshot> ancestors =
        allAncestors.stream()
            .filter(IcebergSnapshotInstants::recordsInstant)
            .collect(Collectors.toList());
    Set<String> recordedInstantKeys = new HashSet<>();
    for (Snapshot snapshot : ancestors) {
      recordedInstantKeys.add(
          instantKey(
              IcebergSnapshotInstants.recordedInstant(snapshot, metaClient.getInstantGenerator())));
    }
    // Snapshots older than the oldest retained one have been expired, by the archiver or by an
    // Iceberg expire-snapshots run, so a completed instant older than the oldest recorded instant
    // is history rather than pending work. A commit that still has its markers is the exception:
    // its publish failed before postCommit deleted them, and under lazy failed-write cleaning a
    // later write lands the first snapshot before the failed commit is rolled back.
    Option<HoodieInstant> oldestRecordedInstant =
        ancestors.isEmpty()
            ? Option.empty()
            : Option.of(
                IcebergSnapshotInstants.recordedInstant(
                    ancestors.get(0), metaClient.getInstantGenerator()));
    Set<String> expiredHistory = new HashSet<>();
    List<HoodieInstant> instants =
        instantsFromHoodieTimeline.stream()
            .map(
                instant -> {
                  if (!instant.isCompleted() || recordedInstantKeys.contains(instantKey(instant))) {
                    return instant;
                  }
                  if (completedBeforeRetainedHistory(instant, oldestRecordedInstant)
                      && !(COMMIT_ACTIONS.contains(instant.getAction())
                          && hasMarkers(metaClient, instant))) {
                    expiredHistory.add(instantKey(instant));
                    return instant;
                  }
                  // Completed in Hudi but not recorded by Iceberg: the write did not finish, so the
                  // next writer rolls it back.
                  return asPending(instant, pendingAction(metaClient, instant));
                })
            .collect(Collectors.toList());
    Map<String, Long> foreignSnapshots = new HashMap<>();
    Set<String> takenInstantTimes =
        instants.stream().map(HoodieInstant::requestedTime).collect(Collectors.toSet());
    String action = metaClient.getCommitActionType();
    // A table that does not adopt the changes of other writers shows only those adopted before.
    boolean adopts = IcebergForeignWrites.adopts(metaClient.getTableConfig().getProps());
    Set<Long> adopted =
        foreignState.foreignSnapshots().stream()
            .filter(foreign -> foreign.kind() == IcebergForeignSnapshots.Kind.ADOPTED)
            .map(foreign -> foreign.snapshot().snapshotId())
            .collect(Collectors.toSet());
    foreignState
        .instantTimes(takenInstantTimes)
        .forEach(
            (snapshotId, instantTime) -> {
              if (!adopts && !adopted.contains(snapshotId)) {
                return;
              }
              HoodieInstant instant =
                  new HoodieInstant(
                      HoodieInstant.State.COMPLETED,
                      action,
                      instantTime,
                      instantTime,
                      InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR);
              instants.add(instant);
              foreignSnapshots.put(instantKey(instant), snapshotId);
            });
    instants.sort(InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR);
    this.expiredHistoryKeys = expiredHistory;
    this.foreignSnapshotIds = foreignSnapshots;
    return instants;
  }

  /**
   * The timeline while no Iceberg table exists. Hudi completes a commit before the hook publishes
   * its snapshot and deletes the commit's markers only after that, so a single completed commit
   * that still has markers is the first write publishing its snapshot, or one whose publish failed,
   * and is reported pending like any commit Iceberg has not recorded: the embedded timeline server
   * rebuilding its view while the hook runs then sees no committed files, and the next writer rolls
   * back a failed publish through those markers. A completed commit without markers finished its
   * publish, and under the single writer this format supports a second commit can only complete
   * after the first was recorded, so either without an Iceberg table means the Iceberg metadata is
   * gone, or the commits were written by a writer without this format on its classpath; reading the
   * table as empty would let a writer rebuild it from nothing. Instants of other actions, such as
   * the rollback of a failed first publish, record nothing before the first snapshot and stay as
   * Hudi reports them; once the first snapshot lands they predate it on both clocks and count as
   * history.
   *
   * @param hasMarkers whether the commit's marker directory still exists
   */
  static List<HoodieInstant> instantsBeforeTheFirstSnapshot(
      String tableName,
      StoragePath basePath,
      List<HoodieInstant> instants,
      Predicate<HoodieInstant> hasMarkers) {
    List<HoodieInstant> completedCommits =
        instants.stream()
            .filter(HoodieInstant::isCompleted)
            .filter(instant -> COMMIT_ACTIONS.contains(instant.getAction()))
            .collect(Collectors.toList());
    if (completedCommits.size() > 1
        || (completedCommits.size() == 1 && !hasMarkers.test(completedCommits.get(0)))) {
      throw new IllegalStateException(
          String.format(
              "Table %s has %d completed commit(s), the latest %s%s, but no Iceberg table at %s:"
                  + " the Iceberg metadata has been removed, or the commits were written without"
                  + " the Iceberg table format on the classpath, and it has to be restored before"
                  + " the table can be used",
              tableName,
              completedCommits.size(),
              completedCommits.get(completedCommits.size() - 1),
              completedCommits.size() == 1 ? " with its markers already deleted" : "",
              basePath));
    }
    return instants.stream()
        .map(
            instant ->
                completedCommits.contains(instant)
                    ? asPending(instant, instant.getAction())
                    : instant)
        .sorted(InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR)
        .collect(Collectors.toList());
  }

  private static boolean hasMarkers(HoodieTableMetaClient metaClient, HoodieInstant instant) {
    StoragePath markerDirectory =
        new StoragePath(metaClient.getMarkerFolderPath(instant.requestedTime()));
    try {
      return metaClient.getStorage().exists(markerDirectory);
    } catch (IOException e) {
      throw new HoodieIOException("Unable to check the markers of " + instant, e);
    }
  }

  /**
   * The action a completed instant has while pending: a clustering completes as a replacecommit and
   * a compaction as a commit, but their requested and inflight files carry the clustering or
   * compaction action, and Hudi reads the plan from the requested file named after the pending
   * instant's action. Shown as an ordinary commit, a compaction would also make the file system
   * view hide the log files committed after it was scheduled.
   */
  private static String pendingAction(HoodieTableMetaClient metaClient, HoodieInstant instant) {
    if (HoodieTimeline.REPLACE_COMMIT_ACTION.equals(instant.getAction())
        && hasPlan(metaClient, HoodieTimeline.CLUSTERING_ACTION, instant)) {
      return HoodieTimeline.CLUSTERING_ACTION;
    }
    if (HoodieTimeline.COMMIT_ACTION.equals(instant.getAction())
        && hasPlan(metaClient, HoodieTimeline.COMPACTION_ACTION, instant)) {
      return HoodieTimeline.COMPACTION_ACTION;
    }
    return instant.getAction();
  }

  private static boolean hasPlan(
      HoodieTableMetaClient metaClient, String planAction, HoodieInstant instant) {
    HoodieInstant requested =
        metaClient
            .getInstantGenerator()
            .createNewInstant(HoodieInstant.State.REQUESTED, planAction, instant.requestedTime());
    StoragePath plan =
        new StoragePath(
            metaClient.getTimelinePath(),
            metaClient.getInstantFileNameGenerator().getFileName(requested));
    try {
      return metaClient.getStorage().exists(plan);
    } catch (IOException e) {
      throw new HoodieIOException("Unable to check the " + planAction + " plan of " + instant, e);
    }
  }

  private static HoodieInstant asPending(HoodieInstant instant, String action) {
    return new HoodieInstant(
        HoodieInstant.State.INFLIGHT,
        action,
        instant.requestedTime(),
        instant.getCompletionTime(),
        InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR);
  }

  /**
   * Whether a completed instant without a snapshot predates the retained Iceberg history on both
   * clocks. Requested time alone is not enough, and neither is completion time: under concurrent
   * writers a commit can complete before the oldest retained instant yet be requested after it,
   * which marks it as one whose hook never ran rather than one whose snapshot was expired, and it
   * has to stay pending so the next writer rolls it back. A savepoint shares the requested time of
   * the commit it keeps, so equal requested times count as older.
   */
  static boolean completedBeforeRetainedHistory(
      HoodieInstant instant, Option<HoodieInstant> oldestRecordedInstant) {
    if (!oldestRecordedInstant.isPresent()
        || instant.getCompletionTime() == null
        || oldestRecordedInstant.get().getCompletionTime() == null) {
      return false;
    }
    HoodieInstant oldest = oldestRecordedInstant.get();
    return InstantComparison.compareTimestamps(
            instant.requestedTime(),
            InstantComparison.LESSER_THAN_OR_EQUALS,
            oldest.requestedTime())
        && InstantComparison.compareTimestamps(
            instant.getCompletionTime(), InstantComparison.LESSER_THAN, oldest.getCompletionTime());
  }
}
