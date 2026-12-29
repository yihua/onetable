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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;

import org.apache.xtable.iceberg.ConcurrentForeignCommits;

/**
 * Snapshots another writer committed to the table through the Iceberg catalog, called foreign
 * snapshots here. They carry no XTable metadata and record no Hudi instant.
 *
 * <p>One that adds or removes no data file and no delete file, such as an empty append, a commit
 * that only sets summary properties, or a rewrite of the manifests, leaves the rows as they are and
 * is ignored.
 *
 * <p>One that adds or removes data files or position deletes is adopted by the next Hudi write: a
 * Hudi commit upserts its rows and deletes, and its snapshot lists the foreign snapshots it adopted
 * under {@link ConcurrentForeignCommits#ADOPTED_SNAPSHOTS}.
 *
 * <p>Any other change (equality deletes, a new schema or partition spec) is refused: Hudi writes
 * fail with a message naming the snapshot, the change and the recovery, while Hudi reads keep
 * working without the change.
 */
public final class IcebergForeignSnapshots {
  /** Totals that every Iceberg commit carries over unchanged unless it changes the table's rows. */
  private static final List<String> TOTALS =
      Arrays.asList(
          SnapshotSummary.TOTAL_DATA_FILES_PROP,
          SnapshotSummary.TOTAL_DELETE_FILES_PROP,
          SnapshotSummary.TOTAL_RECORDS_PROP,
          SnapshotSummary.TOTAL_POS_DELETES_PROP,
          SnapshotSummary.TOTAL_EQ_DELETES_PROP);

  private IcebergForeignSnapshots() {}

  /** A foreign snapshot that changes data or delete files, and whether Hudi can adopt it. */
  private static final class ForeignSnapshot {
    private final Snapshot snapshot;
    /** Why Hudi cannot adopt the snapshot, or null when it can. */
    private final String refusal;

    ForeignSnapshot(Snapshot snapshot, String refusal) {
      this.snapshot = snapshot;
      this.refusal = refusal;
    }
  }

  /** The foreign snapshots of the current ancestry that change data and are not adopted yet. */
  public static final class State {
    private final Table table;
    private final List<Snapshot> ancestors;
    private final List<ForeignSnapshot> notAdopted;

    private State(Table table, List<Snapshot> ancestors, List<ForeignSnapshot> notAdopted) {
      this.table = table;
      this.ancestors = ancestors;
      this.notAdopted = notAdopted;
    }

    /** The snapshots the next Hudi write adopts, oldest first. */
    public List<Snapshot> pendingAdoption() {
      return notAdopted.stream().map(foreign -> foreign.snapshot).collect(Collectors.toList());
    }

    /** Why Hudi may not write to the table, or empty when it may. */
    public Optional<String> refusal() {
      for (ForeignSnapshot foreign : notAdopted) {
        if (foreign.refusal != null) {
          int newer = ancestors.size() - ancestors.indexOf(foreign.snapshot) - 1;
          return Optional.of(refusalMessage(table, foreign, newer));
        }
      }
      return Optional.empty();
    }

    /**
     * The position in the ancestry of the oldest foreign snapshot that changes data and is not
     * adopted, or -1 when there is none.
     */
    public int indexOfFirstNotAdopted() {
      return notAdopted.isEmpty() ? -1 : ancestors.indexOf(notAdopted.get(0).snapshot);
    }
  }

  public static State state(Table table) {
    return state(table, IcebergSnapshotInstants.ancestorsOldestFirst(table));
  }

  /** @param ancestorsOldestFirst the current snapshot's ancestry, oldest first */
  public static State state(Table table, List<Snapshot> ancestorsOldestFirst) {
    Set<Long> adopted = new HashSet<>();
    ancestorsOldestFirst.forEach(
        snapshot -> adopted.addAll(ConcurrentForeignCommits.adoptedSnapshotIds(snapshot)));
    List<ForeignSnapshot> notAdopted = new ArrayList<>();
    for (Snapshot snapshot : ancestorsOldestFirst) {
      if (!IcebergSnapshotInstants.recordsInstant(snapshot)
          && !adopted.contains(snapshot.snapshotId())) {
        classify(table, snapshot).ifPresent(notAdopted::add);
      }
    }
    return new State(table, ancestorsOldestFirst, notAdopted);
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
            new ForeignSnapshot(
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
                new ForeignSnapshot(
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
    List<String> reasons = new ArrayList<>();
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
    String change =
        String.format("%s (operation %s)", String.join(", ", changes), snapshot.operation());
    return Optional.of(
        new ForeignSnapshot(
            snapshot, reasons.isEmpty() ? null : change + ", and " + String.join("; ", reasons)));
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
            + " reads still work but do not see its change. %s. Hudi adopts the appends, position"
            + " deletes, deletion vectors and data file rewrites of other writers, and ignores"
            + " snapshots that add or remove no data or delete file.",
        snapshot.snapshotId(), table.name(), foreign.refusal, recovery);
  }
}
