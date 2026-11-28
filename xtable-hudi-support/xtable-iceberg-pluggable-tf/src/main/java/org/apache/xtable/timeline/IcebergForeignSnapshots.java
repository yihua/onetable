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

import java.text.ParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.hudi.common.table.timeline.HoodieInstantTimeGenerator;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;

/**
 * Snapshots committed to the table through the Iceberg API by a writer other than the Hudi table
 * format, such as an Iceberg append, a row-level delete or a maintenance job. They carry no XTable
 * metadata and record no Hudi instant.
 *
 * <p>One that adds or removes no data file and no delete file, such as an empty append, a commit
 * that only sets summary properties, or a rewrite of the manifests, leaves the rows as Hudi
 * recorded them and is tolerated.
 *
 * <p>One that only appends data files, or adds position deletes or deletion vectors, is adopted:
 * the next Hudi write first commits its change as a Hudi commit of its own, whose snapshot records
 * the foreign snapshots it adopted under {@link #ADOPTED_SNAPSHOTS}. Until then the timeline shows
 * the snapshot as a completed instant that writes no file, and every Hudi instant file write other
 * than the adoption's is refused.
 *
 * <p>Any other change (removed data files, equality deletes, a new schema or partition spec) is
 * refused: Hudi writes fail with a message naming the snapshot, the change and the recovery, while
 * Hudi reads keep working without the change.
 */
public final class IcebergForeignSnapshots {
  /**
   * Summary property of the snapshot of an adoption commit: the foreign snapshots it adopted, each
   * with the instant time the timeline shows it at, as {@code <snapshot id>=<instant time>} pairs
   * separated by commas.
   */
  public static final String ADOPTED_SNAPSHOTS = "xtable.adopted-snapshots";

  /** Totals that every Iceberg commit carries over unchanged unless it changes the table's rows. */
  private static final List<String> TOTALS =
      Arrays.asList(
          SnapshotSummary.TOTAL_DATA_FILES_PROP,
          SnapshotSummary.TOTAL_DELETE_FILES_PROP,
          SnapshotSummary.TOTAL_RECORDS_PROP,
          SnapshotSummary.TOTAL_POS_DELETES_PROP,
          SnapshotSummary.TOTAL_EQ_DELETES_PROP);

  /** The foreign snapshots that the adoption running on this thread adopts. */
  private IcebergForeignSnapshots() {}

  /** What happens to a foreign snapshot that changes data or delete files. */
  public enum Kind {
    /** Adopted by an adoption commit, which recorded its instant time. */
    ADOPTED,
    /** Not adopted yet; the next Hudi write adopts it. */
    ADOPTABLE,
    /** Not adoptable; Hudi writes are refused while it is in the ancestry. */
    REFUSED
  }

  /** A foreign snapshot that changes data or delete files. */
  public static final class ForeignSnapshot {
    private final Snapshot snapshot;
    private final Kind kind;
    private final String change;
    private final String adoptedInstantTime;
    private final boolean appendsData;

    ForeignSnapshot(
        Snapshot snapshot,
        Kind kind,
        String change,
        String adoptedInstantTime,
        boolean appendsData) {
      this.snapshot = snapshot;
      this.kind = kind;
      this.change = change;
      this.adoptedInstantTime = adoptedInstantTime;
      this.appendsData = appendsData;
    }

    public Snapshot snapshot() {
      return snapshot;
    }

    public Kind kind() {
      return kind;
    }
  }

  /** The foreign snapshots of the current ancestry that change data, oldest first. */
  public static final class State {
    private final Table table;
    private final List<Snapshot> ancestors;
    private final List<ForeignSnapshot> foreignSnapshots;

    private State(Table table, List<Snapshot> ancestors, List<ForeignSnapshot> foreignSnapshots) {
      this.table = table;
      this.ancestors = ancestors;
      this.foreignSnapshots = foreignSnapshots;
    }

    public List<ForeignSnapshot> foreignSnapshots() {
      return foreignSnapshots;
    }

    /** The snapshots the next Hudi write adopts, oldest first. */
    public List<Snapshot> pendingAdoption() {
      return foreignSnapshots.stream()
          .filter(foreign -> foreign.kind == Kind.ADOPTABLE)
          .map(ForeignSnapshot::snapshot)
          .collect(Collectors.toList());
    }

    /** Why Hudi may not write to the table at all, or empty when it may. */
    public Optional<String> refusal() {
      for (ForeignSnapshot foreign : foreignSnapshots) {
        if (foreign.kind == Kind.REFUSED) {
          int newer = ancestors.size() - ancestors.indexOf(foreign.snapshot) - 1;
          return Optional.of(refusalMessage(table, foreign, newer));
        }
      }
      return Optional.empty();
    }

    /**
     * Why Hudi may not adopt the pending snapshots of a table whose appended rows it cannot adopt,
     * or empty when none appends data files.
     *
     * @param reason why the appended rows cannot be adopted
     */
    public Optional<String> refusalOfAppends(String reason) {
      for (ForeignSnapshot foreign : foreignSnapshots) {
        if (foreign.kind == Kind.ADOPTABLE && foreign.appendsData) {
          int newer = ancestors.size() - ancestors.indexOf(foreign.snapshot) - 1;
          return Optional.of(
              refusalMessage(
                  table,
                  new ForeignSnapshot(
                      foreign.snapshot,
                      Kind.REFUSED,
                      foreign.change + ", and " + reason,
                      null,
                      true),
                  newer));
        }
      }
      return Optional.empty();
    }

    /**
     * The position in the ancestry of the oldest foreign snapshot that changes data and is not
     * adopted, or -1 when there is none.
     */
    public int indexOfFirstNotAdopted() {
      for (ForeignSnapshot foreign : foreignSnapshots) {
        if (foreign.kind != Kind.ADOPTED) {
          return ancestors.indexOf(foreign.snapshot);
        }
      }
      return -1;
    }

    /**
     * The instant time of each foreign snapshot that is adopted or adoptable, by snapshot id, in
     * ancestry order. An adopted snapshot keeps the time its adoption recorded. Any other gets the
     * time of its commit, moved on by a millisecond while it collides with a given time or does not
     * follow the time of the foreign snapshot before it, so the times are unique and ordered like
     * the snapshots.
     *
     * @param takenInstantTimes requested times of the instants of the Hudi timeline
     */
    public Map<Long, String> instantTimes(Set<String> takenInstantTimes) {
      Set<String> taken = new HashSet<>(takenInstantTimes);
      Map<Long, String> times = new LinkedHashMap<>();
      String previous = null;
      for (ForeignSnapshot foreign : foreignSnapshots) {
        if (foreign.kind == Kind.REFUSED) {
          // Undone by rolling the table back, so it never shows on the timeline.
          continue;
        }
        String time = foreign.adoptedInstantTime;
        if (time == null) {
          time =
              HoodieInstantTimeGenerator.formatDate(new Date(foreign.snapshot.timestampMillis()));
          while (taken.contains(time) || (previous != null && time.compareTo(previous) <= 0)) {
            time = nextMillisecond(time);
          }
        }
        taken.add(time);
        times.put(foreign.snapshot.snapshotId(), time);
        previous = time;
      }
      return times;
    }
  }

  private static String nextMillisecond(String instantTime) {
    try {
      Date date = HoodieInstantTimeGenerator.parseDateFromInstantTime(instantTime);
      return HoodieInstantTimeGenerator.formatDate(new Date(date.getTime() + 1));
    } catch (ParseException e) {
      throw new IllegalStateException("Unable to parse instant time " + instantTime, e);
    }
  }

  public static State state(Table table) {
    return state(table, IcebergSnapshotInstants.ancestorsOldestFirst(table));
  }

  /** @param ancestorsOldestFirst the current snapshot's ancestry, oldest first */
  public static State state(Table table, List<Snapshot> ancestorsOldestFirst) {
    Map<Long, String> adopted = adoptedSnapshots(ancestorsOldestFirst);
    List<ForeignSnapshot> foreign = new ArrayList<>();
    for (Snapshot snapshot : ancestorsOldestFirst) {
      if (IcebergSnapshotInstants.recordsInstant(snapshot)) {
        continue;
      }
      String adoptedInstantTime = adopted.get(snapshot.snapshotId());
      if (adoptedInstantTime != null) {
        foreign.add(new ForeignSnapshot(snapshot, Kind.ADOPTED, null, adoptedInstantTime, false));
      } else {
        classify(table, snapshot).ifPresent(foreign::add);
      }
    }
    return new State(table, ancestorsOldestFirst, foreign);
  }

  /**
   * Why an instant file may not be written now, or empty when it may: a foreign snapshot is
   * refused, or, on a table that does not adopt the changes of other writers, one changes data at
   * all. On a table that adopts them, a pending one blocks nothing: the next Hudi write adopts it,
   * and a commit in flight publishes over it unless they conflict.
   *
   * @param adopt whether the table adopts the changes of other writers
   */
  public static Optional<String> writeRefusal(Table table, boolean adopt) {
    State state = state(table);
    Optional<String> refusal = state.refusal();
    if (refusal.isPresent() || adopt) {
      return refusal;
    }
    for (ForeignSnapshot foreign : state.foreignSnapshots) {
      if (foreign.kind == Kind.ADOPTABLE) {
        int newer = state.ancestors.size() - state.ancestors.indexOf(foreign.snapshot) - 1;
        return Optional.of(
            refusalMessage(
                table,
                new ForeignSnapshot(
                    foreign.snapshot,
                    Kind.REFUSED,
                    foreign.change
                        + ", and the table does not adopt the changes of other writers (set "
                        + "hoodie.table.format.iceberg.foreign-writes=adopt to adopt them)",
                    null,
                    foreign.appendsData),
                newer));
      }
    }
    return Optional.empty();
  }

  /** The adopted foreign snapshots, by id, with the instant time their adoption recorded. */
  static Map<Long, String> adoptedSnapshots(List<Snapshot> ancestorsOldestFirst) {
    Map<Long, String> adopted = new LinkedHashMap<>();
    for (Snapshot snapshot : ancestorsOldestFirst) {
      String value = snapshot.summary().get(ADOPTED_SNAPSHOTS);
      if (value != null) {
        adopted.putAll(parseAdoptedSnapshots(value));
      }
    }
    return adopted;
  }

  public static Map<Long, String> parseAdoptedSnapshots(String value) {
    Map<Long, String> adopted = new LinkedHashMap<>();
    for (String pair : value.split(",")) {
      if (pair.isEmpty()) {
        continue;
      }
      String[] parts = pair.split("=", 2);
      adopted.put(Long.parseLong(parts[0].trim()), parts[1].trim());
    }
    return adopted;
  }

  public static String formatAdoptedSnapshots(Map<Long, String> adopted) {
    return adopted.entrySet().stream()
        .map(entry -> entry.getKey() + "=" + entry.getValue())
        .collect(Collectors.joining(","));
  }

  /**
   * The foreign snapshot's change, or empty when it changes no data or delete file. The manifest
   * list says which manifests the snapshot wrote and how many files each adds or removes, so a
   * snapshot that changes nothing reads no manifest; a rewrite of the manifests writes manifests
   * that only carry existing files over. A writer could still drop files by leaving their manifest
   * out without recording them as removed, which the totals in the snapshot summary then show.
   */
  static Optional<ForeignSnapshot> classify(Table table, Snapshot snapshot) {
    long addedDataFiles = 0;
    long removedDataFiles = 0;
    long addedDeleteFiles = 0;
    long removedDeleteFiles = 0;
    for (ManifestFile manifest : snapshot.allManifests(table.io())) {
      if (manifest.snapshotId() == null || manifest.snapshotId() != snapshot.snapshotId()) {
        continue;
      }
      if (manifest.addedFilesCount() == null || manifest.deletedFilesCount() == null) {
        return Optional.of(
            refused(
                snapshot,
                String.format(
                    "writes manifest %s without file counts, so it may change data (operation %s)",
                    manifest.path(), snapshot.operation())));
      }
      if (manifest.content() == ManifestContent.DATA) {
        addedDataFiles += manifest.addedFilesCount();
        removedDataFiles += manifest.deletedFilesCount();
      } else {
        addedDeleteFiles += manifest.addedFilesCount();
        removedDeleteFiles += manifest.deletedFilesCount();
      }
    }
    List<String> changes = new ArrayList<>();
    addChange(changes, "adds", addedDataFiles, "data file");
    addChange(changes, "removes", removedDataFiles, "data file");
    addChange(changes, "adds", addedDeleteFiles, "delete file");
    addChange(changes, "removes", removedDeleteFiles, "delete file");
    Snapshot parent = snapshot.parentId() == null ? null : table.snapshot(snapshot.parentId());
    if (changes.isEmpty()) {
      if (parent != null) {
        for (String total : TOTALS) {
          String before = parent.summary().get(total);
          String after = snapshot.summary().get(total);
          if (before != null && after != null && !before.equals(after)) {
            return Optional.of(
                refused(
                    snapshot,
                    String.format(
                        "changes %s from %s to %s without adding or removing a file (operation"
                            + " %s)",
                        total, before, after, snapshot.operation())));
          }
        }
      }
      return Optional.empty();
    }
    String change =
        String.format("%s (operation %s)", String.join(", ", changes), snapshot.operation());
    List<String> reasons = new ArrayList<>();
    if (removedDataFiles > 0) {
      reasons.add(
          "removed data files, as a rewrite or a copy-on-write DELETE, UPDATE or MERGE removes,"
              + " are not adopted yet");
    }
    if (addedDeleteFiles > 0 || removedDeleteFiles > 0) {
      List<DeleteFile> deleteFiles = new ArrayList<>();
      snapshot.addedDeleteFiles(table.io()).forEach(deleteFiles::add);
      snapshot.removedDeleteFiles(table.io()).forEach(deleteFiles::add);
      if (deleteFiles.stream().anyMatch(file -> file.content() == FileContent.EQUALITY_DELETES)) {
        reasons.add("Hudi cannot apply equality deletes");
      }
    }
    if (parent != null
        && snapshot.schemaId() != null
        && parent.schemaId() != null
        && !snapshot.schemaId().equals(parent.schemaId())) {
      reasons.add(
          String.format(
              "a change of the schema, from id %d to id %d here, is not adopted yet",
              parent.schemaId(), snapshot.schemaId()));
    }
    if (addedDataFiles > 0 || addedDeleteFiles > 0) {
      // The files the table holds before the snapshot are in the spec Hudi writes.
      Set<Integer> specIds = new HashSet<>();
      if (parent != null) {
        parent
            .allManifests(table.io())
            .forEach(manifest -> specIds.add(manifest.partitionSpecId()));
      }
      List<ContentFile<?>> added = new ArrayList<>();
      snapshot.addedDataFiles(table.io()).forEach(added::add);
      snapshot.addedDeleteFiles(table.io()).forEach(added::add);
      if (!specIds.isEmpty() && added.stream().anyMatch(file -> !specIds.contains(file.specId()))) {
        reasons.add("Hudi cannot express a change of the partition spec");
      }
    }
    return Optional.of(
        reasons.isEmpty()
            ? new ForeignSnapshot(snapshot, Kind.ADOPTABLE, change, null, addedDataFiles > 0)
            : refused(snapshot, change + ", and " + String.join("; ", reasons)));
  }

  private static ForeignSnapshot refused(Snapshot snapshot, String change) {
    return new ForeignSnapshot(snapshot, Kind.REFUSED, change, null, false);
  }

  private static void addChange(List<String> changes, String verb, long count, String noun) {
    if (count > 0) {
      changes.add(String.format("%s %d %s%s", verb, count, noun, count == 1 ? "" : "s"));
    }
  }

  /**
   * @param newerSnapshots how many snapshots of the ancestry were committed after the refused one
   */
  private static String refusalMessage(Table table, ForeignSnapshot foreign, int newerSnapshots) {
    Snapshot snapshot = foreign.snapshot;
    Long parentId = snapshot.parentId();
    String recovery;
    if (parentId == null) {
      recovery =
          "It has no parent snapshot to roll back to, so the Iceberg metadata has to be restored"
              + " from a copy taken before it";
    } else if (table.snapshot(parentId) == null) {
      recovery =
          String.format(
              "Its parent snapshot %d has been expired, so it cannot be rolled back to, and the"
                  + " Iceberg metadata has to be restored from a copy taken before it",
              parentId);
    } else {
      recovery =
          String.format(
              "To recover, roll the Iceberg table back to the parent snapshot %d, with"
                  + " table.manageSnapshots().rollbackTo(%d).commit() or, in Spark, CALL"
                  + " <catalog>.system.rollback_to_snapshot('<table>', %d)%s, and make the change"
                  + " through Hudi instead",
              parentId,
              parentId,
              parentId,
              newerSnapshots == 0
                  ? ""
                  : String.format(
                      ", which also drops the %d snapshot(s) committed after it; Hudi rolls back"
                          + " its own commits among them on its next write",
                      newerSnapshots));
    }
    return String.format(
        "Iceberg snapshot %d of table %s was committed by a writer other than the Hudi table"
            + " format and %s. Hudi does not adopt that change, so Hudi and Iceberg readers would"
            + " see different rows and a Hudi write could lose updates or bring deleted rows back:"
            + " Hudi writes are refused while the snapshot is in the table's history, and Hudi"
            + " reads still work but do not see its change. %s. Appends, position deletes and"
            + " deletion vectors of other writers are adopted at the next Hudi write, and"
            + " snapshots that add or remove no data or delete file are tolerated.",
        snapshot.snapshotId(), table.name(), foreign.change, recovery);
  }
}
