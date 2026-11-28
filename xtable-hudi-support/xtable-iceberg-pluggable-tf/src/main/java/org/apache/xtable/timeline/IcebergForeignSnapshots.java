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
import java.util.List;
import java.util.Optional;

import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;

/**
 * Snapshots committed to the table through the Iceberg API by a writer other than the Hudi table
 * format, such as an Iceberg append, a row-level delete or a maintenance job. They record no Hudi
 * instant.
 *
 * <p>One that adds or removes no data file and no delete file, such as an empty append, a commit
 * that only sets summary properties, or a rewrite of the manifests, leaves the rows as Hudi
 * recorded them and is tolerated. One that does is not represented in Hudi: Hudi readers would not
 * see its change, and a Hudi write would build on file versions Iceberg no longer agrees with,
 * losing updates of rows only Iceberg has or bringing back rows Iceberg deleted. Hudi writes are
 * refused while such a snapshot is in the current snapshot's ancestry; see {@link
 * IcebergActiveTimeline}.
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

  /** Why Hudi may not write to the table, or empty when it may; see the class description. */
  public static Optional<String> refusal(Table table) {
    return refusal(table, IcebergSnapshotInstants.ancestorsOldestFirst(table));
  }

  /**
   * Why Hudi may not write to the table, or empty when it may: the oldest snapshot in the given
   * ancestry that another writer committed and that changes data or delete files.
   *
   * @param ancestorsOldestFirst the current snapshot's ancestry, oldest first
   */
  public static Optional<String> refusal(Table table, List<Snapshot> ancestorsOldestFirst) {
    for (int i = 0; i < ancestorsOldestFirst.size(); i++) {
      Snapshot snapshot = ancestorsOldestFirst.get(i);
      Optional<String> change = foreignDataChange(table, snapshot);
      if (change.isPresent()) {
        return Optional.of(
            refusalMessage(table, snapshot, change.get(), ancestorsOldestFirst.size() - i - 1));
      }
    }
    return Optional.empty();
  }

  /**
   * The position in the given ancestry, oldest first, of the oldest snapshot that another writer
   * committed and that changes data or delete files, or -1 when there is none.
   */
  public static int indexOfFirstRefused(Table table, List<Snapshot> ancestorsOldestFirst) {
    for (int i = 0; i < ancestorsOldestFirst.size(); i++) {
      if (foreignDataChange(table, ancestorsOldestFirst.get(i)).isPresent()) {
        return i;
      }
    }
    return -1;
  }

  private static Optional<String> foreignDataChange(Table table, Snapshot snapshot) {
    return IcebergSnapshotInstants.recordsInstant(snapshot)
        ? Optional.empty()
        : dataChange(table, snapshot);
  }

  /**
   * What the snapshot changes in the table's data or delete files, or empty when it changes
   * neither. The manifest list says which manifests the snapshot wrote and how many files each adds
   * or removes, so no manifest is read: a rewrite of the manifests writes manifests that only carry
   * existing files over. A writer could still drop files by leaving their manifest out without
   * recording them as removed, which the totals in the snapshot summary then show.
   */
  static Optional<String> dataChange(Table table, Snapshot snapshot) {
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
            String.format(
                "writes manifest %s without file counts, so it may change data (operation %s)",
                manifest.path(), snapshot.operation()));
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
    if (!changes.isEmpty()) {
      return Optional.of(
          String.format("%s (operation %s)", String.join(", ", changes), snapshot.operation()));
    }
    Snapshot parent = snapshot.parentId() == null ? null : table.snapshot(snapshot.parentId());
    if (parent != null) {
      for (String total : TOTALS) {
        String before = parent.summary().get(total);
        String after = snapshot.summary().get(total);
        if (before != null && after != null && !before.equals(after)) {
          return Optional.of(
              String.format(
                  "changes %s from %s to %s (operation %s)",
                  total, before, after, snapshot.operation()));
        }
      }
    }
    return Optional.empty();
  }

  private static void addChange(List<String> changes, String verb, long count, String noun) {
    if (count > 0) {
      changes.add(String.format("%s %d %s%s", verb, count, noun, count == 1 ? "" : "s"));
    }
  }

  /**
   * @param newerSnapshots how many snapshots of the ancestry were committed after the refused one
   */
  static String refusalMessage(Table table, Snapshot snapshot, String change, int newerSnapshots) {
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
            + " format and %s. Hudi does not record that change, so Hudi and Iceberg readers would"
            + " see different rows and a Hudi write could lose updates or bring deleted rows back:"
            + " Hudi writes are refused while the snapshot is in the table's history, and Hudi"
            + " reads still work but do not see its change. %s. Snapshots another writer commits"
            + " without adding or removing data or delete files, such as an empty append or"
            + " rewrite_manifests, are tolerated.",
        snapshot.snapshotId(), table.name(), change, recovery);
  }
}
